"""A runner removes a container or network of its own project in mid-run only by the creation proof that its registry holds, by the ID recorded at creation.

Failure modes, listed on Dec 16 2026 before the code (card "deletions without a creation proof", round 2, item 3):

- The Kafka runner removes its registry's container with ``compose rm`` of the service name, and the PostgreSQL runner its container and network with
  ``compose down`` of the project name: whatever holds that name or that project label then goes, with no proof that the run made it.
- A container whose creation the registry does not prove, or whose name shows another label now, is removed.
- The name is taken by another container between the proof and the removal, and the removal of the name reaches it.
- A read of the ID that fails, or that is not one full ID, counts as an identity.
- A removal whose read-back does not show the name absent counts as done, and the entries after a refused one are removed all the same.

Added Dec 16 2026, round 3 (Sol, P1 High): the ID that two later reads agree on is no creation proof. The engine got stop and rm for an unrelated ID while
a separate read of the name showed the run's label. The ID removed is the one recorded right after the run's own create, in the same reply as the run's
label; a name that now answers another ID refuses the whole removal with nothing sent.
"""

from __future__ import annotations

import ast
import unittest
from dataclasses import dataclass, field
from types import SimpleNamespace

from tests.fast import owned_removal, run_registry
from tests.fast.runner_import import E2E

FIRST = "a" * 64
SECOND = "b" * 64


LABEL = "surgical-risk.run=0a1b2c"


@dataclass(frozen=True)
class Entry:
    kind: str
    name: str
    label: str = LABEL


def reply(found: str, label: str = LABEL) -> tuple[int, str, str]:
    """The reply of the one identity read: the ID and the labels of the same object, as JSON, on one line."""
    key, _, value = label.partition("=")
    return 0, f'"{found}" {{"{key}": "{value}"}}\n', ""


@dataclass
class FakeCleaner:
    """The shared cleaner as ``remove_proven`` calls it: the proof of each entry, the identity reads of its exact name and the engine's changes."""

    proved: set[str] = field(default_factory=set)
    ids: dict[str, list[tuple[int, str, str]]] = field(default_factory=dict)
    left: set[str] = field(default_factory=set)
    sent: list[list[str]] = field(default_factory=list)
    # Whether the retirement of a name can be written, and the names retired so far.
    writable: bool = True
    retired: list[str] = field(default_factory=list)

    @property
    def registry(self) -> SimpleNamespace:
        """The run record, which takes the retirement of each name before anything is sent."""
        return SimpleNamespace(retire=self.retire)

    def retire(self, entry: Entry, *, removed: bool) -> None:
        if not removed or self.sent:
            raise AssertionError("a name is retired before the first command, for its removal")
        if not self.writable:
            raise run_registry.RegistryWriteError(run_registry.GateState(), "a synthetic write that failed")
        self.retired.append(entry.name)

    def destroyer(self, entry: Entry, verb: str, identity: str) -> tuple[int, str]:
        """The gate's one stop or removal of an entry by its recorded ID, with the words that ``run_registry.act_words`` builds."""
        self.sent.append(run_registry.act_words(verb, run_registry.Entry(1, entry.kind, entry.name, entry.label), identity=identity))
        return 0, ""

    def prove(self, entry: Entry) -> bool:
        return entry.name in self.proved

    def labelled(self, entry: Entry) -> bool | None:
        raise AssertionError("a label read apart from the ID proves nothing of the object that the ID names")

    def read(self, words: list[str]) -> tuple[int, str, str]:
        replies = self.ids.get(words[-1], [])
        return replies.pop(0) if replies else (1, "", "No such object")

    def absent(self, entry: Entry) -> bool:
        return entry.name not in self.left


CONTAINER = Entry("container", "p_synthetic-postgres-1")
NETWORK = Entry("network", "p_synthetic_default")
CREATED = {CONTAINER.name: FIRST, NETWORK.name: SECOND}


def proven(*entries: Entry, now: dict[str, str] | None = None) -> tuple[FakeCleaner, owned_removal.CreationIds]:
    """A cleaner whose registry proves ``entries``, with the IDs recorded at their creation (``CREATED``), and whose reads of each name now answer ``now``."""
    names = {entry.name for entry in entries}
    cleaner = FakeCleaner(proved=set(names), ids={name: [reply(CREATED[name])] for name in names})
    created = owned_removal.CreationIds()
    created.record(cleaner, entries)
    found = now or CREATED
    cleaner.ids = {name: [reply(found[name])] for name in names}
    return cleaner, created


class RemoveProven(unittest.TestCase):
    def test_control_proven_entries_are_removed_by_the_id_recorded_at_creation_containers_first(self) -> None:
        cleaner, created = proven(CONTAINER, NETWORK)
        self.assertTrue(owned_removal.remove_proven(cleaner, created, [NETWORK, CONTAINER]))
        self.assertEqual([["stop", "--time", "30", FIRST], ["rm", "--force", "--volumes", FIRST], ["network", "rm", SECOND]], cleaner.sent)
        self.assertEqual([CONTAINER.name, NETWORK.name], cleaner.retired)

    def test_a_retirement_that_cannot_be_written_sends_nothing(self) -> None:
        cleaner, created = proven(CONTAINER, NETWORK)
        cleaner.writable = False
        self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER, NETWORK]))
        self.assertEqual([], cleaner.sent)

    def test_review_p1_a_name_that_now_answers_another_id_with_the_runs_label_sends_nothing(self) -> None:
        """Sol, Dec 16, P1: two reads agreed on an unrelated ID while a separate read showed the run's label, and the engine got stop and rm for that ID."""
        unrelated = "c" * 64
        cleaner, created = proven(CONTAINER, NETWORK, now={CONTAINER.name: FIRST, NETWORK.name: unrelated})
        self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER, NETWORK]))
        self.assertEqual([], cleaner.sent)

    def test_no_id_recorded_at_creation_sends_nothing(self) -> None:
        for label, record in (
            ("never recorded", []),
            ("a failed read at creation", [(1, "", "No such object")]),
            ("another label at creation", [reply(FIRST, "surgical-risk.run=ffffff")]),
            ("no proof at creation", None),
        ):
            with self.subTest(label):
                cleaner = FakeCleaner(proved={CONTAINER.name}, ids={CONTAINER.name: list(record or [])})
                created = owned_removal.CreationIds()
                if record is None:
                    cleaner.proved.clear()
                    cleaner.ids[CONTAINER.name] = [reply(FIRST)]
                if record != []:
                    created.record(cleaner, [CONTAINER])
                cleaner.proved.add(CONTAINER.name)
                cleaner.ids[CONTAINER.name] = [reply(FIRST)]
                self.assertIsNone(created.of(CONTAINER))
                self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER]))
                self.assertEqual([], cleaner.sent)

    def test_an_entry_without_the_registrys_proof_now_removes_nothing(self) -> None:
        cleaner, created = proven(CONTAINER, NETWORK)
        cleaner.proved.discard(NETWORK.name)
        self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER, NETWORK]))
        self.assertEqual([], cleaner.sent)

    def test_a_read_now_that_is_not_one_whole_reply_of_the_recorded_id_and_the_runs_label_removes_nothing(self) -> None:
        for label, answer in (
            ("a failed read", (1, "", "No such object")),
            ("an error text", (0, reply(FIRST)[1], "warning")),
            ("another label", reply(FIRST, "surgical-risk.run=ffffff")),
            ("a short ID", reply("abc123")),
            ("two lines", (0, reply(FIRST)[1] * 2, "")),
            ("no line end", (0, reply(FIRST)[1][:-1], "")),
        ):
            with self.subTest(label):
                cleaner, created = proven(CONTAINER)
                cleaner.ids[CONTAINER.name] = [answer]
                self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER]))
                self.assertEqual([], cleaner.sent)

    def test_a_removal_that_no_read_shows_gone_fails_and_stops_there(self) -> None:
        cleaner, created = proven(CONTAINER, NETWORK)
        cleaner.left.add(CONTAINER.name)
        self.assertFalse(owned_removal.remove_proven(cleaner, created, [CONTAINER, NETWORK]))
        self.assertEqual([["stop", "--time", "30", FIRST], ["rm", "--force", "--volumes", FIRST]], cleaner.sent)

    def test_a_removed_entry_forgets_its_id_so_a_second_removal_needs_a_new_creation(self) -> None:
        cleaner, created = proven(CONTAINER)
        self.assertTrue(owned_removal.remove_proven(cleaner, created, [CONTAINER]))
        self.assertIsNone(created.of(CONTAINER))

    def test_only_a_container_or_a_network_is_taken(self) -> None:
        with self.assertRaises(ValueError):
            owned_removal.remove_proven(FakeCleaner(), owned_removal.CreationIds(), [Entry("volume", "v")])


class RunnersUseTheProof(unittest.TestCase):
    """The two runner sites remove through ``remove_proven`` and never by a Compose verb that removes by a service or project name."""

    SITES = {"stack_kafka": "registry_restarts", "stack_postgres": "recreate"}

    def test_each_site_removes_through_the_proof_and_sends_no_compose_rm_or_down(self) -> None:
        for runner, function in self.SITES.items():
            path = E2E / f"{runner}.py"
            if not path.is_file():
                self.skipTest("the untracked runners are not on this machine")
            with self.subTest(runner=runner):
                (found,) = [node for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.FunctionDef) and node.name == function]
                strings = {node.value for node in ast.walk(found) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
                self.assertEqual(set(), strings & {"rm", "down"})
                calls = {ast.unparse(node.func) for node in ast.walk(found) if isinstance(node, ast.Call)}
                self.assertIn("owned_removal.remove_proven", calls)

    def test_each_up_of_the_removed_names_records_their_ids_at_creation(self) -> None:
        for runner, function in {"stack_kafka": "up", "stack_postgres": "deploy"}.items():
            path = E2E / f"{runner}.py"
            if not path.is_file():
                self.skipTest("the untracked runners are not on this machine")
            with self.subTest(runner=runner):
                found = [node for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.FunctionDef) and node.name == function]
                calls = {ast.unparse(node.func).rsplit(".", 1)[-1] for each in found for node in ast.walk(each) if isinstance(node, ast.Call)}
                self.assertIn("record", calls)


if __name__ == "__main__":
    unittest.main()

"""The Docker read-back that ends each runner stop case of the slow group fails on a planted leftover, on a listing that fails and on no engine.

The planted leftovers are real Docker objects that carry the run label of this test's own random token. Each plant follows five rules, so that a test never
touches what it did not make and never takes a removal for done that did not happen:

1. Its name is random and proven free first: an exact-name listing that is whole and empty. A name that is taken, or a listing that is not whole, fails the
   plant before anything is made.
2. The ID that its create command answered is kept (a volume's create answers its name, which the proof made the plant's own).
3. It is removed only by that ID, and only after an inspect shows the label that the plant gave it. The inspect counts only when it is whole: exit 0, an
   empty standard error and the one line of the label. A plant that cannot prove the label removes nothing and fails.
4. After its removal, a whole listing of the kind by ID, filtered at the engine by the plant's own label, must not show the plant (``absent``), and it must
   have shown it before. A removal that exits 0 and removes nothing fails the test.
5. A container is made from an image that the test builds itself from an empty archive (``docker import``) with ``--pull=never``, and removes by ID after.
   The engine needs no image and no network.

The read-back must fail on each plant while it is there and pass once it is removed. The engine's refusal and a listing that times out are read from the real
``docker`` command with a bad engine address or a tiny deadline. The replies that no engine gives (a listing that exits 0 with a diagnostic, a cut row) and the
state that no engine may be put in are read in ``tests/slow/test_docker_read_back_rules.py``, against a stand-in whose plants are these same tests.

Failure modes covered here:

- A leftover container, volume, network or image that carries the run's label passes the read-back.
- The Spark slot holds a container with the run's owner label and the read-back passes.
- A listing that fails or times out is read as an empty one, so a clean read-back is claimed with no answer.
- No engine answers and the case skips or passes instead of failing with a named refusal.
- A plant removes a volume or network that is not its own, or removes by a name, or an inspect that wrote a diagnostic authorizes a removal.
- A removal exits 0 and removes nothing, and the test passes with the plant still in the engine.
- A failure text shows a value of the engine.
"""

from __future__ import annotations

import re
import secrets
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts.stack.spark_slot import OWNER_LABEL, SLOT_NAME, new_owner
from tests.fast.run_registry import RUN_LABEL
from tests.slow import docker_read_back
from tests.slow.docker_read_back import EngineRefused, ReadBackFailed

NO_ENGINE = {"DOCKER_HOST": "unix:///nonexistent/docker.sock"}
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
# The label of the fixture image: not the run label, so that the read-back never lists the image that a plant container is made from.
FIXTURE_LABEL = "surgical-risk.stop_rule_fixture"
COMMAND_FAILED = "a Docker command that makes, reads or removes a plant failed"
NOT_WHOLE_ANSWER = "the create of a plant answered with something other than its one whole ID"
NAME_TAKEN = "the name of a plant is taken or was not proven free, so nothing was made"
NOT_OWN = "an object could not be proven to be the plant's own by a whole inspect of its label, so nothing was removed"
NOT_LISTED = "the engine did not list a plant by its ID before its removal, so a read-back by ID after it proves nothing"
STILL_THERE = "a plant was still listed by its ID after its removal"
STILL_FOUND = "the read-back of a clean engine showed an object"
SLOT_HELD = "environment refusal: the one Spark slot is held by another container, so the slot plant cannot be made: run this test when it is free"
# Where the label of each kind is in the answer of its inspect.
LABELS = {"container": ".Config.Labels", "image": ".Config.Labels", "volume": ".Labels", "network": ".Labels"}
REMOVALS = {"container": ["container", "rm", "--force"], "volume": ["volume", "rm"], "network": ["network", "rm"], "image": ["image", "rm"]}


def real(arguments: list[str]) -> str:
    """The standard output of one real docker command that must exit 0: the way a test makes, reads and removes its own plants."""
    code, out, _ = docker_read_back.engine()(arguments)
    if code != 0:
        raise AssertionError(COMMAND_FAILED)
    return out


def one_line(out: str, form: re.Pattern[str] | None = None) -> str:
    """The one whole line of an answer. An answer of another shape, or one that is not of ``form``, fails the plant."""
    if not out.endswith("\n") or out.count("\n") != 1 or not out.strip() or (form is not None and form.fullmatch(out[:-1]) is None):
        raise AssertionError(NOT_WHOLE_ANSWER)
    return out[:-1]


class Plants(unittest.TestCase):
    def setUp(self) -> None:
        docker_read_back.require_engine(docker_read_back.engine())
        self.token = secrets.token_hex(8)
        self.owner = new_owner()
        self.name = f"stop_rule_plant_{self.token}"
        self.addCleanup(self.assert_read_back_clean)

    def assert_read_back_clean(self) -> None:
        if docker_read_back.read_back([self.token], self.owner):
            self.fail("the plants of this test were not all removed")

    def prove_free(self, kind: str, option: str) -> None:
        """Fail unless the exact-name listing ``option`` of ``kind`` is whole and empty: the plant's name is then free, and the plant makes it."""
        if docker_read_back.listing(docker_read_back.engine(), kind, [option]):
            raise AssertionError(NAME_TAKEN)

    def own(self, kind: str, ident: str, key: str, value: str) -> None:
        """Remove ``ident`` at the end of the test, by that ID alone, and only when an inspect shows the label ``key=value`` that the plant gave it."""
        self.addCleanup(self.remove_own, kind, ident, key, value)

    def remove_own(self, kind: str, ident: str, key: str, value: str) -> None:
        docker = docker_read_back.engine()
        code, out, err = docker([kind, "inspect", "--format", "{{index " + LABELS[kind] + ' "' + key + '"}}', ident])
        if code != 0 or err or out != f"{value}\n":
            raise AssertionError(NOT_OWN)
        label = f"{key}={value}"
        listed = not docker_read_back.absent(docker, kind, ident, label)
        real([*REMOVALS[kind], ident])
        if not docker_read_back.absent(docker, kind, ident, label):
            raise AssertionError(STILL_THERE)
        if not listed:
            raise AssertionError(NOT_LISTED)

    def image(self) -> str:
        """An image that this test builds from an empty archive, with no pull, and removes by its ID at the end. A container made from it is only created."""
        reference = f"stop_rule_fixture_{self.token}:plant"
        self.prove_free("image", f"reference={reference}")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stop_rule_fixture_")))
        archive = folder / "empty.tar"
        with tarfile.open(archive, "w"):
            pass
        ident = one_line(real(["image", "import", "--change", f"LABEL {FIXTURE_LABEL}={self.token}", str(archive), reference]), IMAGE_ID)
        self.own("image", ident, FIXTURE_LABEL, self.token)
        return ident

    def container(self, name: str, key: str, value: str) -> str:
        """A container that is created and never started, from this test's image, with the label ``key=value``. Its create answered ID is removed by that ID."""
        image = self.image()
        code, out, _ = docker_read_back.engine()(["container", "create", "--pull=never", "--name", name, "--label", f"{key}={value}", image, "/bin/true"])
        if code != 0:
            raise EngineRefused(SLOT_HELD) if name == SLOT_NAME else AssertionError(COMMAND_FAILED)
        ident = one_line(out, CONTAINER_ID)
        self.own("container", ident, key, value)
        return ident

    def test_a_clean_engine_gives_an_empty_read_back(self) -> None:
        if docker_read_back.read_back([self.token], self.owner):
            self.fail(STILL_FOUND)

    def test_a_planted_container_with_the_run_label_fails_the_read_back(self) -> None:
        self.prove_free("container", f"name=^/{self.name}$")
        self.container(self.name, RUN_LABEL, self.token)
        found = docker_read_back.read_back([self.token], self.owner)
        self.assertTrue(found == [f"container {self.name}"], "the read-back did not show the planted container")

    def test_a_planted_volume_with_the_run_label_fails_the_read_back(self) -> None:
        self.prove_free("volume", f"name=^{self.name}$")
        made = one_line(real(["volume", "create", "--label", f"{RUN_LABEL}={self.token}", self.name]))
        self.own("volume", made, RUN_LABEL, self.token)
        found = docker_read_back.read_back([self.token], self.owner)
        self.assertTrue(made == self.name and found == [f"volume {self.name}"], "the read-back did not show the planted volume")

    def test_a_planted_network_with_the_run_label_fails_the_read_back(self) -> None:
        self.prove_free("network", f"name=^{self.name}$")
        made = one_line(real(["network", "create", "--label", f"{RUN_LABEL}={self.token}", self.name]), CONTAINER_ID)
        self.own("network", made, RUN_LABEL, self.token)
        found = docker_read_back.read_back([self.token], self.owner)
        self.assertTrue(found == [f"network {self.name}"], "the read-back did not show the planted network")

    def test_a_container_of_the_run_owner_in_the_spark_slot_fails_the_read_back(self) -> None:
        if docker_read_back.slot_rows(docker_read_back.engine()):
            raise EngineRefused(SLOT_HELD)
        self.container(SLOT_NAME, OWNER_LABEL, self.owner)
        found = docker_read_back.read_back([self.token], self.owner)
        self.assertTrue(found == [f"spark slot {SLOT_NAME}"], "the read-back did not show the container in the slot")

    def test_a_container_of_another_owner_in_the_spark_slot_is_not_the_runs(self) -> None:
        if docker_read_back.slot_rows(docker_read_back.engine()):
            raise EngineRefused(SLOT_HELD)
        self.container(SLOT_NAME, OWNER_LABEL, new_owner())
        if docker_read_back.read_back([self.token], self.owner):
            self.fail(STILL_FOUND)


class NoAnswer(unittest.TestCase):
    def test_an_engine_that_does_not_answer_is_a_named_refusal(self) -> None:
        with self.assertRaisesRegex(EngineRefused, "environment refusal: no Docker engine answered"):
            docker_read_back.require_engine(docker_read_back.engine(NO_ENGINE))

    def test_a_listing_that_fails_fails_the_read_back(self) -> None:
        with self.assertRaises(ReadBackFailed):
            docker_read_back.read_back([secrets.token_hex(8)], new_owner(), NO_ENGINE)

    def test_a_listing_that_fails_fails_the_read_back_even_with_no_run_label_to_list(self) -> None:
        with self.assertRaises(ReadBackFailed):
            docker_read_back.read_back([], new_owner(), NO_ENGINE)

    def test_a_listing_that_times_out_fails_the_read_back(self) -> None:
        with self.assertRaisesRegex(ReadBackFailed, "timed out"):
            docker_read_back.listing(docker_read_back.engine(NO_ENGINE, timeout=0.001), "volume")


if __name__ == "__main__":
    unittest.main()

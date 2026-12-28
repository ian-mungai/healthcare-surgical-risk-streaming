"""Lead answer Q2 to rule E9.9 (c), Dec 9 2026: a third-party program may stay on the third-party allowance of ``tests/fast/test_reply_sources.py``
only with its own whole-form check of its output: exit status 0, nothing on standard error, and every line complete and of its exact form. ``tool_lines`` and
``tool_document`` (``tests/fast/whole_reply.py``) are those checks, and the runners' reads of Docker's inspection, Docker's container list, ``docker stats``
and Kafka's topic list go through them. The runners are Git-ignored, so a class is skipped where its runner is not present. Synthetic values only."""

from __future__ import annotations

import json
import re
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED
from tests.fast.whole_reply import tool_document, tool_lines

NAME = re.compile(r"[a-z_]+")


class ToolLines(unittest.TestCase):
    def test_whole_lines_of_the_form_with_a_clean_exit_are_read(self) -> None:
        found = tool_lines(0, "alpha\nbeta\n", "", NAME)
        self.assertEqual(["alpha", "beta"], [item[0] for item in found or []])
        self.assertEqual([], tool_lines(0, "", "", NAME))

    def test_any_other_output_is_no_reading(self) -> None:
        for label, code, out, err in (
            ("a failed exit", 1, "alpha\n", ""),
            ("a line on standard error", 0, "alpha\n", "WARNING: synthetic\n"),
            ("a cut last line", 0, "alpha\nbe", ""),
            ("a line of another form", 0, "alpha\nBeta 2\n", ""),
            ("an empty line", 0, "alpha\n\n", ""),
            ("a carriage return", 0, "alpha\r\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(tool_lines(code, out, err, NAME))


class ToolDocument(unittest.TestCase):
    def test_one_document_and_its_line_break_with_a_clean_exit_is_read(self) -> None:
        self.assertEqual({"a": [1]}, tool_document(0, '{"a": [1]}\n', ""))

    def test_any_other_output_is_no_document(self) -> None:
        for label, code, out, err in (
            ("a failed exit", 1, "{}\n", ""),
            ("a line on standard error", 0, "{}\n", "synthetic\n"),
            ("no line break", 0, "{}", ""),
            ("two documents", 0, "{}\n{}\n", ""),
            ("a key twice", 0, '{"a": 1, "a": 2}\n', ""),
            ("no document", 0, "null text\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(tool_document(code, out, err))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class JoinedMemoryRead(unittest.TestCase):
    """``docker stats`` of the joined stack's memory peaks: every line whole and in its tab-separated form, with nothing on standard error."""

    IDENTIFIER = "a" * 64

    def read(self, out: str, err: str = "") -> dict[str, float]:
        joined: Any = import_runner("stack_joined")
        run = SimpleNamespace(peaks={}, running_containers=lambda: {self.IDENTIFIER: "postgres"})
        with mock.patch.object(joined, "run_command", return_value=SimpleNamespace(returncode=0, stdout=out, stderr=err)):
            joined.Run.read_memory(run)
        peaks: dict[str, float] = run.peaks
        return peaks

    def test_a_whole_listing_gives_the_peak(self) -> None:
        self.assertEqual({"postgres": 12.5}, self.read(f"{self.IDENTIFIER}\tsynthetic-postgres-1\t12.5MiB / 1GiB\n"))

    def test_a_listing_beside_a_warning_or_cut_or_of_another_form_raises(self) -> None:
        line = f"{self.IDENTIFIER}\tsynthetic-postgres-1\t12.5MiB / 1GiB\n"
        for label, out, err in (
            ("a warning on standard error", line, "WARNING: synthetic\n"),
            ("a cut last line", line[:-1], ""),
            ("a line of another form", line + "synthetic free text\n", ""),
        ):
            with self.subTest(label), self.assertRaises(RuntimeError):
                self.read(out, err)


class IpAddresses(unittest.TestCase):
    """``ip -o -4 addr show``: one line for each address, in its one-line form (synthetic addresses of the documentation ranges)."""

    LISTING = (
        "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever\n"
        "2: eth0    inet 192.0.2.10/24 brd 192.0.2.255 scope global eth0\\       valid_lft forever preferred_lft forever\n"
        "3: tailscale0    inet 100.64.0.1/32 scope global tailscale0\\       valid_lft forever preferred_lft forever\n"
    )

    def test_the_addresses_of_a_whole_listing_but_the_loopback_ones_are_read(self) -> None:
        from tests.fast.whole_reply import ip_addresses

        self.assertEqual(["100.64.0.1", "192.0.2.10"], ip_addresses(0, self.LISTING, ""))

    def test_a_listing_that_is_not_whole_gives_no_addresses(self) -> None:
        from tests.fast.whole_reply import ip_addresses

        for label, code, out, err in (
            ("a failed exit", 1, self.LISTING, ""),
            ("a line on standard error", 0, self.LISTING, "synthetic warning\n"),
            ("a cut last line", 0, self.LISTING[:-1], ""),
            ("a line of another form", 0, self.LISTING + "inet 198.51.100.1\n", ""),
            ("an address with no prefix", 0, "2: eth0    inet 192.0.2.10 scope global eth0\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(ip_addresses(code, out, err))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class KafkaTopicList(unittest.TestCase):
    def listed(self, code: int, out: str, err: str) -> bool:
        joined: Any = import_runner("stack_joined")
        wanted = sorted(
            line.split()[0] for line in (joined.ROOT / "compose" / "kafka" / "topics.txt").read_text().splitlines() if line.strip() and not line.startswith("#")
        )
        run = mock.Mock()
        run.compose_run.return_value = (code, out.replace("{topics}", "".join(f"{name}\n" for name in wanted)), err)
        run.ports = {"apicurio": 1}
        with mock.patch.object(joined, "local_reply", side_effect=OSError("synthetic")):
            joined.streaming_cases(run)
        return bool(run.record.check.call_args_list[0].args[3])

    def test_the_whole_list_is_credited(self) -> None:
        self.assertTrue(self.listed(0, "__consumer_offsets\n{topics}", ""))

    def test_a_list_that_is_not_whole_is_not_credited(self) -> None:
        for label, code, out, err in (
            ("a warning on standard error", 0, "{topics}", "WARN synthetic\n"),
            ("a cut last line", 0, "{topics}" + "partial", ""),
            ("a line of another form", 0, "{topics}" + "two words\n", ""),
        ):
            with self.subTest(label):
                self.assertFalse(self.listed(code, out, err))


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class DockerPortList(unittest.TestCase):
    def bound(self, out: str, err: str) -> bool:
        proof: Any = import_runner("catalog_proof")
        stack, record = mock.Mock(), mock.Mock()
        stack.docker_split.return_value = (0, out, err)
        with mock.patch.object(proof, "host_states", return_value={"192.0.2.10": "refused"}):
            proof.ports_case(stack, record, None)
        return bool(record.check.call_args.args[3])

    def test_the_whole_document_is_credited(self) -> None:
        self.assertTrue(self.bound(json.dumps({"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]}) + "\n", ""))

    def test_a_document_beside_a_warning_or_cut_is_not_credited(self) -> None:
        document = json.dumps({"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]})
        self.assertFalse(self.bound(document + "\n", "WARNING: synthetic\n"))
        self.assertFalse(self.bound(document, ""))


@unittest.skipUnless(present("silver_cases"), SKIPPED)
class SparkContainerReads(unittest.TestCase):
    def container(self, reply: tuple[int, str, str]) -> str:
        silver: Any = import_runner("silver_cases")
        stack = SimpleNamespace(compose=["docker", "compose"], run=mock.Mock(return_value=reply))
        return str(silver.Stack.container(stack, "synthetic"))

    def percentages(self, reply: tuple[int, str, str]) -> list[float]:
        silver: Any = import_runner("silver_cases")
        stack = SimpleNamespace(run=mock.Mock(return_value=reply), running_spark=lambda: ["a" * 12, "b" * 12])
        return list(silver.Stack.cpu_percentages(stack))

    def test_one_whole_container_id_is_read(self) -> None:
        self.assertEqual("ab" * 32, self.container((0, "ab" * 32 + "\n", "")))
        for label, reply in (
            ("a warning", (0, "ab" * 32 + "\n", "warning\n")),
            ("two ids", (0, "ab" * 32 + "\n" + "cd" * 32 + "\n", "")),
            ("cut", (0, "ab" * 32, "")),
        ):
            with self.subTest(label):
                self.assertEqual("", self.container(reply))

    def test_a_cpu_figure_for_each_running_container_is_read_only_from_whole_lines(self) -> None:
        self.assertEqual([12.5, 3.0], self.percentages((0, "12.50%\n3%\n", "")))
        for label, reply in (("a warning", (0, "12.50%\n3%\n", "warning\n")), ("one row short", (0, "12.50%\n", "")), ("cut", (0, "12.50%\n3", ""))):
            with self.subTest(label):
                self.assertEqual([], self.percentages(reply))


if __name__ == "__main__":
    unittest.main()

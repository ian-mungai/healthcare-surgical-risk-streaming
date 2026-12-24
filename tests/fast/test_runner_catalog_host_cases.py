"""The cases of the catalog proof that the host mode ran on 2026-11-24 are shaped by what the host answered, not by what the local mode answers.

The runner stays untracked, so each test skips when it is not on this machine. The stand-ins answer as the live host did (run 20261125T000359Z): Trino's
``lake`` catalog follows ``main``, which holds no proof table, and ``lake_pinned`` holds it at the run's tag. The job prints the fixed line
``<job>: timeout`` after other lines. The AWS CLI refuses ``--body /dev/null`` with exit 252. No Docker, Spark, SSH or host runs here.

Failure modes covered here:

- The read-only case sends its insert and its drop to ``lake``, where the table does not exist on the host, and reads TABLE_NOT_FOUND where it needs
  PERMISSION_DENIED. The host-transport case reuses the drop and fails with it.
- The deadline case waits for a message with a duration that the job never prints, or for a line that is not the job's own, or for another exit code.
- The Trino workload's write is sent with a body that the CLI refuses before it sends anything, so the refusal is not the bucket's. The probe key may
  also exist after the write without the case noticing.
- The host mode reads "the table on main" and the later write's row count from a constant: it substitutes the rows it wrote, or 25, and passes on a main
  that moved.
- A private trunk whose seed commit fails is not in the list of references to delete, and stays in Nessie. The trunk is made outside the ``try`` whose
  ``finally`` runs the cleanup, so a seed that answers 503 leaves it behind.
- The refusal of a workload is read as AccessDenied from any text that holds the word, so another code (``InvalidRequest``) or another operation passes.
- The job gets no deadline of 3 seconds, or the workload checks mount the folder of the other workload, or the probe key that is listed is not the one that
  was written, and the case still passes.
- An SSH warning on the standard error of a call is read as part of an answer (the key count).
- The message of the job that cannot work with Nessie is any text with those words, and not the job's own row of the result table.
- A listing answer with no ``KeyCount``, or with ``Contents``, is taken for an empty listing.
- A client that a signal ended (a negative exit code) is taken as the answer of a creation, and its entry reads back as clean by a listing.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import re
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock
from urllib.parse import unquote, urlsplit

from scripts import results
from scripts.project_config import ROOT
from scripts.stack.job_workloads import service_of
from scripts.stack.nessie import NessieError
from scripts.stack.trino import TrinoError
from spark import launcher
from tests.fast import gate_issued, proven_gate, run_minimal, run_registry, workload_storage
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.runner_import import import_runner
from tests.fast.test_aistor_workload_grants import file_access
from tests.fast.test_dagster_image import AWS_CLI_REFERENCE
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_verified_merges import job_reply
from tests.fast.test_workload_storage import DENIED

E2E = Path(__file__).resolve().parents[1] / "e2e"
BUCKET = "bucket-x"
PINNED_SPARK = "example.invalid/spark@sha256:" + "a" * 64
# The Compose service of the catalog proof's Spark job: the service of its workload.
SERVICE = "spark_maintenance"
TAG_STATE = "ready"


def runner() -> ModuleType:
    return import_runner("catalog_proof")


RUN_HEX = "0a1b2c3d"
# What ``docker image inspect --format {{.Id}}`` prints for an image that the host holds.
IMAGE_ID = "sha256:" + "e" * 64 + "\n"
# The row that the proof job writes right after Nessie answered its creation of the branch.
CREATED = results.line("catalog_proof_branch_created")


def record() -> Any:
    gated = import_runner("catalog_proof").GATED_CHECKS
    return run_minimal.MinimalRecord(feature="catalog host cases", slug="catalog_proof", rerun="none", sources=(E2E / "catalog_proof.py",), gated=gated)


def failed(run: Any) -> list[str]:
    return [item.case for item in run.observations if not item.passed]


def registry() -> run_registry.Registry:
    folder = tempfile.TemporaryDirectory(prefix="catalog_cases_")
    unittest.addModuleCleanup(folder.cleanup)
    return run_registry.Registry(Path(folder.name), RUN_HEX)


def observation(run: Any, case: str) -> Any:
    return next(item for item in run.observations if item.case == case)


class HostTrino:
    """The Trino of the live host: ``lake`` follows main (no proof table there), ``lake_pinned`` is pinned to the tag (the table is there)."""

    def __init__(self, rows: int = 10, pinned_answer: str = "PERMISSION_DENIED") -> None:
        self.rows = rows
        self.pinned_answer = pinned_answer
        self.queries: list[str] = []

    def query(self, sql: str) -> list[list[Any]]:
        self.queries.append(sql)
        catalog = re.search(r"\b(lake_pinned|lake)\.", sql)
        if catalog is None:
            raise AssertionError(sql)
        pinned = catalog.group(1) == "lake_pinned"
        if sql.startswith(("CREATE", "INSERT", "DROP")):
            name = self.pinned_answer if pinned else ("PERMISSION_DENIED" if sql.startswith("CREATE") else "TABLE_NOT_FOUND")
            if name == "accepted":
                return []
            raise TrinoError("refused", error_name=name)
        if not pinned:
            raise TrinoError("table not found", error_name="TABLE_NOT_FOUND")
        if sql.startswith("SHOW TABLES"):
            return [["numbers"]]
        if "snapshot_id" in sql:
            return [[7]]
        if sql.startswith("SELECT count"):
            return [[self.rows]]
        return [[n, n * n] for n in range(1, self.rows + 1)]


# Each stand-in stack by the key that its target's ``via`` names, for the gate's one launcher (``engine_of_stacks``).
STACKS: dict[str, Stack] = {}


def engine_of_stacks(program: str, args: list[str], **options: Any) -> Any:
    """The gate's launcher in these cases: a command sent over a stand-in stack's ``via`` goes to that stack's engine, as ``sudo docker ...`` over SSH."""
    if program != "stand-in":
        raise AssertionError("a command reached a launcher beside the stand-in stacks")
    return STACKS[args[0]].engine("ssh", [args[-1]], **options)


def refused_write(registry: run_registry.Registry, entry: run_registry.Entry) -> None:
    """Settle a probe write that the bucket refused, through the gate: its genuine listings of the key in ``BUCKET`` before and after the write show no
    version of the key."""
    page = {"Versions": [], "IsTruncated": False, "Name": BUCKET, "Prefix": entry.name}
    listing = SimpleNamespace(returncode=0, stdout=json.dumps(page) + "\n", stderr="")
    words = list(proven_gate.version_listing(BUCKET, entry.name))
    with mock.patch.object(proven_gate, "run_command", return_value=listing):
        before = proven_gate.engine(registry, words, timeout=1)
        after = proven_gate.engine(registry, words, timeout=1)
    proven_gate.settle_object(registry, entry, bucket=BUCKET, before=before, after=after, read=lambda _version: None, digest="", code=254, refused=True)


def setUpModule() -> None:
    patcher = mock.patch.object(proven_gate, "run_command", engine_of_stacks)
    patcher.start()
    unittest.addModuleCleanup(patcher.stop)


class Stack:
    """The parts of the runner's ``Stack`` that these cases call. ``jobs`` answers the Spark job, ``aws`` answers each ``docker`` call."""

    def __init__(self, jobs: Callable[[list[str], dict[str, str] | None], tuple[int, str, str, float]] | None = None, aws: Any = None) -> None:
        self.jobs = jobs
        self.aws = aws
        self.left: list[str] = []
        self.probes: dict[str, Any] = {}
        self.job_calls: list[tuple[list[str], dict[str, str] | None]] = []
        self.docker_calls: list[tuple[str, ...]] = []
        # Round 18: the gate runs each AWS one-off over this target's "SSH" (``via``), here the engine of this stack, which answers the one-off's create,
        # start, state and removal and hands its ``run --rm`` command to ``docker_split``. A one-off whose start ends with the SSH exit 255 lost the
        # connection: every read of the engine after it fails the same way (``lost``).
        key = str(id(self))
        STACKS[key] = self
        self.target = SimpleNamespace(
            remove_file=lambda path: None, run=lambda *a, **k: (0, "", ""), via=["stand-in", key], python="python3", project="surgical_risk"
        )
        self.engine = OneOffEngine(lambda words, _stdin: self.docker_split(*words), other=self.lost, remote_lost=255)

    def lost(self, words: list[str]) -> tuple[int, str, str]:
        self.docker_calls.append(tuple(words))
        return 255, "", "ssh: connection reset\n"

    def job(self, arguments: list[str], environment: dict[str, str] | None = None) -> tuple[int, str, str, float]:
        self.job_calls.append((arguments, environment))
        if self.jobs is None:
            raise AssertionError("no job answers")
        return self.jobs(arguments, environment)

    def spark_containers(self) -> list[str]:
        return self.left

    def docker_split(self, *arguments: str, timeout: float = 0) -> tuple[int, str, str]:
        self.docker_calls.append(arguments)
        if self.aws is None:
            raise AssertionError("no docker answers")
        answer: tuple[int, str, str] = self.aws(arguments)
        return answer

    def docker(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
        code, out, err = self.docker_split(*arguments, timeout=timeout)
        return code, out + err

    def docker_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
        code, out, _ = self.docker_split(*arguments, timeout=timeout)
        return code, out

    def container(self, service: str) -> str:
        return ""

    def pin_trino(self, reference: str | None, scratch_file: str) -> float | None:
        return 2.0


TRUNK = f"proof_trunk_{RUN_HEX}"


def proof_of(module: ModuleType, stack: Any, trino: Any = None, nessie: Any = None, run: Any = None, trunk: str = TRUNK) -> Any:
    """A catalog proof with a registry of its own, to which its record is bound."""
    made, run = registry(), run or record()
    run.bind(made)
    return module.Proof(stack, nessie or HostNessie(), trino or HostTrino(), run, made, trunk, "pin.env")


class ReadOnly(unittest.TestCase):
    def test_every_write_targets_the_catalog_that_is_pinned_to_the_tag(self) -> None:
        module = runner()
        self.assertEqual(set(module.WRITES), {"create table", "insert", "drop table"})
        for label, sql in module.WRITES.items():
            self.assertRegex(sql, r"\blake_pinned\.catalog_proof\.", label)
            self.assertNotRegex(sql, r"\blake\.", label)

    def test_the_read_only_case_passes_for_the_answers_of_the_host(self) -> None:
        module = runner()
        proof = proof_of(module, Stack())
        proof.rows_at_tag = 10
        proof.read_only()
        self.assertEqual(failed(proof.record), [])
        self.assertIn("insert refused: True", observation(proof.record, "Trino is read-only").observed)

    def test_the_read_only_case_fails_when_the_pinned_catalog_accepts_a_write(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(), HostTrino(pinned_answer="accepted"))
        proof.rows_at_tag = 10
        proof.read_only()
        self.assertEqual(failed(proof.record), ["Trino is read-only"])

    def test_the_read_only_case_fails_when_a_write_is_refused_for_another_reason(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(), HostTrino(pinned_answer="TABLE_NOT_FOUND"))
        proof.rows_at_tag = 10
        proof.read_only()
        self.assertEqual(failed(proof.record), ["Trino is read-only"])

    def test_the_read_only_case_fails_when_the_rows_changed(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(), HostTrino(rows=9))
        proof.rows_at_tag = 10
        proof.read_only()
        self.assertEqual(failed(proof.record), ["Trino is read-only"])

    def test_the_host_transport_case_meets_the_refusal_of_the_pinned_catalog(self) -> None:
        module = runner()
        trino = HostTrino()
        proof = proof_of(module, Stack(), trino)
        with mock.patch.object(module, "ExecTrino", lambda stack: trino):
            proof.exec_transport()
        self.assertEqual(failed(proof.record), [])
        self.assertIn("refused with PERMISSION_DENIED: True", observation(proof.record, "host transport").observed)

    def test_the_host_transport_case_fails_when_its_rows_differ(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(), HostTrino())
        with mock.patch.object(module, "ExecTrino", lambda stack: HostTrino(rows=3)):
            proof.exec_transport()
        self.assertEqual(failed(proof.record), ["host transport"])


def spark_name(module: ModuleType) -> str:
    """The job name that the runner passes: the module that the Spark service's entrypoint runs."""
    name: str = module.SPARK_JOB
    return name


class DeadlineLine(unittest.TestCase):
    def answers(self, module: ModuleType, late: tuple[int, str, str, float]) -> Stack:
        def jobs(arguments: list[str], environment: dict[str, str] | None) -> tuple[int, str, str, float]:
            if environment and "NESSIE_URI" in environment:
                return 1, "", results.line("catalog_proof_catalog_error"), 6.0
            if (environment or {}).get("JOB_DEADLINE_SECONDS") != "3":
                return 0, "RESULT {}\n", results.line("exited_0"), 30.0
            return late

        return Stack(jobs)

    def run_case(self, module: ModuleType, late: tuple[int, str, str, float], left: list[str] | None = None) -> Any:
        stack = self.answers(module, late)
        stack.left = left or []
        proof = proof_of(module, stack)
        proof.bounded_failures()
        return proof.record

    def test_the_job_name_is_the_one_of_the_spark_service_and_of_the_job(self) -> None:
        module = runner()
        name = spark_name(module)
        self.assertEqual(name, "catalog_proof")
        service = (ROOT / "compose" / "services" / f"{service_of(name)}.yml").read_text()
        self.assertEqual(SERVICE, service_of(name))
        self.assertIn(f"\n  {SERVICE}:\n", service)
        self.assertIn(f'JOB = "{name}"', (ROOT / "spark" / "jobs" / f"{name}.py").read_text())

    def test_the_fixed_line_alone_passes_and_after_other_stderr_lines_does_not(self) -> None:
        module = runner()
        noise = "WARNING: Using incubator modules\nSet by the cluster manager (via SPARK_LOCAL_DIRS)\n"
        self.assertEqual(failed(self.run_case(module, (124, "", f"{spark_name(module)}: timeout\n", 4.0))), [])
        run = self.run_case(module, (124, "", f"{noise}{spark_name(module)}: timeout\n", 4.0))
        self.assertEqual(failed(run), ["a job past its deadline"])

    def test_the_late_job_is_given_a_deadline_of_three_seconds_and_nothing_else(self) -> None:
        module = runner()
        stack = self.answers(module, (124, "", f"{spark_name(module)}: timeout\n", 4.0))
        proof = proof_of(module, stack)
        proof.bounded_failures()
        late = [environment for _, environment in stack.job_calls if environment and "JOB_DEADLINE_SECONDS" in environment]
        self.assertEqual(late, [{"JOB_DEADLINE_SECONDS": "3"}])
        self.assertEqual(failed(proof.record), [])

    def test_the_message_of_the_job_that_cannot_work_with_nessie_is_its_own_line(self) -> None:
        module = runner()
        for message in (
            "at org.apache.spark: cannot work with Nessie: trace\n",
            "table_checks: cannot work with Nessie: x\n",
            f"{spark_name(module)}: could not reach the catalog; cannot work with Nessie\n",
            f"{spark_name(module)}: cannot work with Nessie\n",
        ):
            with self.subTest(message=message):

                def jobs(arguments: list[str], environment: dict[str, str] | None, message: str = message) -> tuple[int, str, str, float]:
                    if environment and "NESSIE_URI" in environment:
                        return 1, "", message, 6.0
                    return 124, "", f"{spark_name(module)}: timeout\n", 4.0

                proof = proof_of(module, Stack(jobs))
                proof.bounded_failures()
                self.assertEqual(failed(proof.record), ["no route to Nessie"])

    def test_the_old_message_with_a_duration_does_not_pass(self) -> None:
        module = runner()
        run = self.run_case(module, (124, "", f"{spark_name(module)}: did not finish within 3 seconds\n", 4.0))
        self.assertEqual(failed(run), ["a job past its deadline"])

    def test_a_line_with_a_duration_added_does_not_pass(self) -> None:
        module = runner()
        run = self.run_case(module, (124, "", f"{spark_name(module)}: timeout after 3 seconds\n", 4.0))
        self.assertEqual(failed(run), ["a job past its deadline"])

    def test_the_line_of_another_job_does_not_pass(self) -> None:
        module = runner()
        run = self.run_case(module, (124, "", "table_checks: timeout\n", 4.0))
        self.assertEqual(failed(run), ["a job past its deadline"])

    def test_another_exit_code_does_not_pass(self) -> None:
        module = runner()
        run = self.run_case(module, (1, "", f"{spark_name(module)}: timeout\n", 4.0))
        self.assertEqual(failed(run), ["a job past its deadline"])

    def test_a_container_left_behind_does_not_pass(self) -> None:
        module = runner()
        run = self.run_case(module, (124, "", f"{spark_name(module)}: timeout\n", 4.0), left=["abc"])
        self.assertEqual(failed(run), ["no route to Nessie", "a job past its deadline"])

    def test_the_case_no_longer_expects_a_duration_in_the_message(self) -> None:
        runner()
        self.assertNotIn("did not finish within", (E2E / "catalog_proof.py").read_text())


def rendered_config(trino: str | None, spark: str | None) -> str:
    """The standard output of ``docker compose config --format json``: the WAREHOUSE_LOCATION of each engine's service, or none when its value is None."""
    services: dict[str, dict[str, Any]] = {
        name: {"environment": {"WAREHOUSE_LOCATION": value, "AWS_REGION": "us-east-1"} if value is not None else {"AWS_REGION": "us-east-1"}}
        for name, value in (("trino", trino), (SERVICE, spark))
    }
    services[SERVICE]["image"] = PINNED_SPARK
    return json.dumps({"name": "p", "services": services})


# What the pinned AWS command line writes for AIStor's refusals: an empty line, then its own name and level, the code and the operation.
DENIED_LIST, DENIED_PUT, DENIED_DELETE = (DENIED.format(operation) for operation in ("ListObjectsV2", "PutObject", "DeleteObject"))
# A synthetic version ID of the form that S3 gives an object of a versioned bucket.
VERSION_ID = "3sL4kqtJlcpXroDTVmqk.0xK_9j1ZzQp"
# The version of a probe key that was in the bucket before the run's write.
PRIOR_VERSION = "priorVersionOfTheKey.0000000000"
PARAMETER = "aws: [ERROR]: An error occurred (ParamValidation): Error parsing parameter '--body': Blob values must be a path to a file.\n"
# What S3 answers to a ListObjectsV2 of a key that holds no object (the stand-in adds the ``Prefix`` asked for and the ``ContinuationToken`` sent).
EMPTY_ANSWER: dict[str, Any] = {"IsTruncated": False, "Name": BUCKET, "MaxKeys": 1000, "KeyCount": 0}
# The AWS command line of the workload one-offs, as the Dagster image pins it, and the grants of the deploy.
CLI_IMAGE = AWS_CLI_REFERENCE
GRANTS = file_access()
# The configuration that the host mode reads (``.env``), synthetic.
CONFIGURATION = {"S3_BUCKET": BUCKET}


def workload_cases(module: ModuleType, proof: Any) -> None:
    """The workload cases of the host mode on the synthetic bucket."""
    module.workload_cases(proof, BUCKET)


def printed_listing(after: list[str], answer: dict[str, Any]) -> str:
    """What the AWS CLI prints for the S3 response ``answer``: with ``--query KeyCount --output text`` the count, or ``None`` when the answer holds none;
    else the JSON document, which is the response itself only with ``--no-paginate``. The paginated form keeps the listed entries and not the count (the
    ``ListObjectsV2`` pagination of the CLI merges ``Contents`` and ``CommonPrefixes`` only)."""
    if "--query" in after:
        return f"{answer.get('KeyCount', 'None')}\n"
    if "--no-paginate" not in after:
        answer = {name: value for name, value in answer.items() if name in ("Contents", "CommonPrefixes")}
    return json.dumps(answer, indent=4) + "\n"


class AwsOfTheHost:
    """The AWS CLI image as the host ran it: ``--body /dev/null`` is refused with exit 252, and a write from the Trino role is refused with AccessDenied.

    Each answer is ``(exit code, stdout, stderr)``: the CLI writes its errors to stderr, and ssh adds ``warning`` to the stderr of every call. ``bucket``
    holds the keys that exist, and a test adds the probe key of the run to it before the write. ``calls`` holds what each call asked for, with the workload
    whose folder it mounted.
    """

    def __init__(
        self,
        *,
        accept_write: bool = False,
        other_error: str = DENIED_LIST,
        delete_error: str = DENIED_DELETE,
        write_error: str = DENIED_PUT,
        warning: str = "",
        empty_listing: dict[str, Any] | None = None,
        printed: str | None = None,
        listing_exit: int = 0,
        listing_error: str = "",
        write_exit: int = 254,
        version: str = VERSION_ID,
        listed_version: str = VERSION_ID,
        pages: Callable[[str], dict[str, dict[str, Any]]] | None = None,
        sessions: dict[str, str] | None = None,
        warehouse: Callable[[str, str], tuple[int, str]] | None = None,
    ) -> None:
        # The workload whose session each workload's folder holds, when it is not its own, and the answer of a warehouse listing for a workload and its prefix
        # (``None``: the store's own page).
        self.sessions = sessions or {}
        self.warehouse = warehouse
        # The pages of the Trino probe key's listing by the continuation token that asks for each ("" for the first), made from the key; and each token asked.
        self.pages = pages
        self.tokens: list[str] = []
        self.write_exit = write_exit
        # What the CLI prints as the version of an accepted write, and the words of each delete that was sent.
        self.version = version
        self.deletes: list[list[str]] = []
        # The version that an accepted write makes, as the bucket's version listing shows it, and the versions of each key: a key in ``bucket`` that no
        # write of the case made holds one version, PRIOR_VERSION.
        self.listed_version = listed_version
        self.versions: dict[str, list[str]] = {}
        # Called when a write is sent, with its key: what the run had recorded by then.
        self.at_put: Callable[[str], None] = lambda key: None
        # The S3 response for a key that holds no object, and a text that the probe listing prints in place of any rendering of it.
        self.empty_listing = EMPTY_ANSWER if empty_listing is None else empty_listing
        self.printed = printed
        self.listing_exit = listing_exit
        self.listing_error = listing_error
        self.accept_write = accept_write
        self.bucket: set[str] = set()
        self.other_error = other_error
        self.delete_error = delete_error
        self.write_error = write_error
        self.warning = warning
        self.calls: list[tuple[str, str]] = []
        self.put_key = ""
        self.listed_keys: list[str] = []

    def __call__(self, arguments: tuple[str, ...]) -> tuple[int, str, str]:
        words = list(arguments)
        text = " ".join(words)
        workload = re.search(r"/run/workload_access/(maintenance|trino):", text)
        if workload is None:
            raise AssertionError(text)
        # Every one-off of the cases names AIStor and nothing else, or the stand-in answers nothing.
        workload_storage.require_aistor(words, "surgical_risk", workload.group(1), CLI_IMAGE)
        after = words[words.index(CLI_IMAGE) + 1 :]
        script = " ".join(after[after.index("-c") + 1 :]) if "sh" in words and "-c" in after else ""
        if "--entrypoint" in words:
            if "sh" not in words or after[:1] != ["-c"]:
                raise AssertionError(text)
            code, out, err = self.shell(script, workload.group(1))
        else:
            code, out, err = self.cli(after, workload.group(1))
        return code, out, err + self.warning

    def holds(self, workload: str, mode: str, prefix: str) -> bool:
        """Whether the session in the folder of ``workload`` may make the call, by the grants of the deploy."""
        return workload_storage.holds(GRANTS[self.sessions.get(workload, workload)], mode, prefix)

    def versions_of(self, key: str) -> list[str]:
        return self.versions.get(key, [PRIOR_VERSION] if key in self.bucket else [])

    def shell(self, script: str, workload: str) -> tuple[int, str, str]:
        read = re.search(r"aws s3api get-object --bucket \S+ --key (\S+) --version-id (\S+) .*sha256sum", script)
        if read is not None:
            self.calls.append((workload, "version read"))
            if read.group(2) not in self.versions_of(read.group(1)):
                return 254, "", "An error occurred (NoSuchVersion) when calling the GetObject operation: no such version\n"
            return 0, f"{hashlib.sha256(b'probe').hexdigest()}  -\n", ""
        put = re.search(r"aws s3api put-object .*--bucket (\S+) --key (\S+) --body (\S+)", script)
        if put is None:
            return 0, "", ""
        self.calls.append((workload, "put"))
        self.at_put(put.group(2))
        if put.group(3) == "/dev/null" or "printf" not in script or f"> {put.group(3)}" not in script:
            return 252, "", PARAMETER
        prefix = put.group(2).rpartition("/")[0]
        if workload == "maintenance" and not self.holds(workload, "write", prefix):
            # The write into raw_records, which AIStor refuses. The planted answers of these cases are the Trino write's.
            return 254, "", DENIED_PUT
        self.put_key = put.group(2)
        if self.accept_write or self.holds(workload, "write", prefix):
            self.versions[self.put_key] = [*self.versions_of(self.put_key), self.listed_version]
            self.bucket.add(self.put_key)
            asked = "--query VersionId --output text" in script
            return 0, f"{self.version}\n" if asked else '{"ETag": "x"}\n', ""
        return self.write_exit, "", self.write_error

    def cli(self, after: list[str], workload: str) -> tuple[int, str, str]:
        if after[:2] == ["s3api", "put-object"]:
            return 252, "", PARAMETER
        if after[:2] == ["s3api", "delete-object"] and after[after.index("--key") + 1].startswith("records_input/"):
            self.calls.append((workload, "delete elsewhere"))
            return (0, "", "") if self.holds(workload, "delete", "records_input") else (254, "", self.delete_error)
        if after[:2] == ["s3api", "delete-object"]:
            self.calls.append((workload, "delete"))
            self.deletes.append(after)
            key = after[after.index("--key") + 1]
            left = [version for version in self.versions_of(key) if "--version-id" in after and version != after[after.index("--version-id") + 1]]
            self.versions[key] = left
            if not left:
                self.bucket.discard(key)
            return 0, "", ""
        if after[:2] == ["s3api", "list-object-versions"]:
            key = after[after.index("--prefix") + 1]
            self.calls.append((workload, "version list"))
            listed = [{"Key": key, "VersionId": version, "IsLatest": version == self.versions_of(key)[-1]} for version in self.versions_of(key)]
            return 0, json.dumps({"Versions": listed, "IsTruncated": False, "Name": after[after.index("--bucket") + 1], "Prefix": key}) + "\n", ""
        if after[:2] == ["s3api", "list-objects-v2"]:
            prefix = after[after.index("--prefix") + 1]
            sent = after[after.index("--continuation-token") + 1] if "--continuation-token" in after else ""
            asked = {"Prefix": prefix, **({"ContinuationToken": sent} if sent else {})}
            if prefix == "landing/":
                self.calls.append((workload, "other list"))
                if not self.holds(workload, "read", "landing"):
                    return 254, "", self.other_error
                return 0, printed_listing(after, {**asked, **EMPTY_ANSWER}), ""
            if "write_probe" in prefix:
                self.calls.append((workload, "probe list"))
                if workload == "maintenance":
                    return 0, printed_listing(after, {**asked, **EMPTY_ANSWER}), ""
                self.listed_keys.append(prefix)
                if self.listing_exit:
                    return self.listing_exit, self.printed or printed_listing(after, {**asked, **EMPTY_ANSWER}), self.listing_error
                if self.printed is not None:
                    return 0, self.printed, ""
                if self.pages is not None:
                    self.tokens.append(sent)
                    # A page's field given as None is one that the page leaves out.
                    page = {name: value for name, value in {**asked, **self.pages(prefix)[sent]}.items() if value is not None}
                    return 0, printed_listing(after, page), ""
                held = {**EMPTY_ANSWER, "KeyCount": 1, "Contents": [{"Key": prefix}]}
                return 0, printed_listing(after, {**asked, **(held if prefix in self.bucket else self.empty_listing)}), ""
            self.calls.append((workload, "warehouse list"))
            if not self.holds(workload, "read", "warehouse"):
                return 254, "", DENIED_LIST
            if self.warehouse is not None:
                return (*self.warehouse(workload, prefix), "")
            page = {**EMPTY_ANSWER, **asked, "MaxKeys": 1, "KeyCount": 1, "IsTruncated": True, "NextContinuationToken": "synthetic-token"}
            return 0, printed_listing(after, {**page, "Contents": [{"Key": f"{prefix}synthetic/data.parquet"}]}), ""
        raise AssertionError(after)


class ProbeObjectOwnership(unittest.TestCase):
    """The probe objects of the workload cases are in the registry before their writes, and only a write that was not refused is the run's to delete."""

    def run_case(self, aws: AwsOfTheHost, *, leftover: bool = False) -> tuple[ModuleType, Any, Stack, list[list[str]]]:
        module = runner()
        stack = Stack(aws=aws)
        proof = proof_of(module, stack)
        if leftover:
            aws.bucket.add(f"warehouse/catalog_proof/trino_write_probe_{proof.suffix}")
        registered: list[list[str]] = []
        aws.at_put = lambda key: registered.append([entry.name for entry in proof.registry.entries("object") if entry.name == key])
        workload_cases(module, proof)
        return module, proof, stack, registered

    def cleaned(self, module: ModuleType, proof: Any, stack: Stack) -> bool:
        cleaner = module.host_cleaner(proof.registry, stack)
        for entry in proof.registry.entries("object"):
            cleaner.remove(entry)
        return bool(cleaner.objects_clear(()))

    def test_each_probe_key_is_in_the_registry_before_its_write_is_sent(self) -> None:
        _, proof, _, registered = self.run_case(AwsOfTheHost())
        keys = [entry.name for entry in proof.registry.entries("object")]
        self.assertEqual(2, len(keys))
        self.assertEqual([[key] for key in keys], registered)
        self.assertTrue(all(proof.suffix in key for key in keys))

    def test_the_host_teardown_removes_the_registered_objects_first(self) -> None:
        self.assertEqual("object", runner().HOST_REMOVAL_ORDER[0])

    def test_a_refused_write_is_never_deleted_and_reads_back_clean(self) -> None:
        aws = AwsOfTheHost()
        module, proof, stack, _ = self.run_case(aws)
        self.assertTrue(self.cleaned(module, proof, stack))
        self.assertNotIn("delete", [call for _, call in aws.calls])

    def test_an_object_that_was_there_before_a_refused_write_is_never_deleted_and_is_not_clean(self) -> None:
        aws = AwsOfTheHost()
        module, proof, stack, _ = self.run_case(aws, leftover=True)
        self.assertFalse(self.cleaned(module, proof, stack))
        self.assertNotIn("delete", [call for _, call in aws.calls])
        self.assertTrue(aws.bucket)

    def test_a_write_that_succeeded_is_deleted_by_its_exact_version_and_never_read_back_as_gone(self) -> None:
        aws = AwsOfTheHost(accept_write=True)
        module, proof, stack, _ = self.run_case(aws)
        self.assertFalse(self.cleaned(module, proof, stack))
        (delete,) = aws.deletes
        self.assertEqual(["--bucket", BUCKET, "--key", aws.put_key, "--version-id", VERSION_ID], delete[2:])
        self.assertNotIn(VERSION_ID, json.dumps([item.__dict__ for item in proof.record.observations]))

    def test_a_write_that_succeeded_is_deleted_by_the_version_that_the_listing_shows_whatever_it_printed(self) -> None:
        # Round 18, rule G2: the version that a write prints proves nothing; the run owns the one version that its listing after the write shows as new.
        for version in ("None", "null", "", "two words", '{"ETag": "x"}', "anotherVersionThatItPrinted"):
            with self.subTest(version=version):
                aws = AwsOfTheHost(accept_write=True, version=version)
                module, proof, stack, _ = self.run_case(aws)
                self.assertFalse(self.cleaned(module, proof, stack))
                (delete,) = aws.deletes
                self.assertEqual(["--bucket", BUCKET, "--key", aws.put_key, "--version-id", VERSION_ID], delete[2:])

    def test_a_write_over_an_object_that_was_there_deletes_only_the_new_version(self) -> None:
        aws = AwsOfTheHost(accept_write=True)
        module, proof, stack, _ = self.run_case(aws, leftover=True)
        self.assertFalse(self.cleaned(module, proof, stack))
        (delete,) = aws.deletes
        self.assertEqual(VERSION_ID, delete[-1])
        self.assertEqual([PRIOR_VERSION], aws.versions[aws.put_key])

    def test_a_write_that_failed_before_it_was_sent_deletes_nothing_that_is_there_and_is_not_clean(self) -> None:
        for code, error in ((125, "docker: Error response from daemon\n"), (255, "ssh: connection reset\n"), (1, "mktemp: cannot make a file\n")):
            with self.subTest(code=code):
                aws = AwsOfTheHost(write_exit=code, write_error=error)
                module, proof, stack, _ = self.run_case(aws, leftover=True)
                self.assertFalse(self.cleaned(module, proof, stack))
                self.assertEqual([], aws.deletes)
                self.assertTrue(aws.bucket)

    def test_a_write_whose_client_a_signal_ended_stays_unresolved_whatever_it_printed(self) -> None:
        for code in (-15, -9):
            with self.subTest(code=code):
                aws = AwsOfTheHost(write_exit=code, write_error=DENIED_PUT)
                module, proof, stack, _ = self.run_case(aws)
                (entry,) = [entry for entry in proof.registry.entries("object") if entry.name == aws.put_key]
                self.assertFalse(proof.registry.ended(entry), "a signal exit ended the probe's creation")
                self.assertIn(entry, proof.registry.unresolved())
                self.assertFalse(self.cleaned(module, proof, stack))
                self.assertEqual([], aws.deletes)

    def test_a_write_with_no_clear_answer_is_never_deleted_and_is_not_clean_with_nothing_listed(self) -> None:
        aws = AwsOfTheHost(write_exit=255, write_error="ssh: connection reset")
        module, proof, stack, _ = self.run_case(aws)
        self.assertFalse(self.cleaned(module, proof, stack))
        self.assertEqual([], aws.deletes)


def truncated(token: str) -> dict[str, Any]:
    """A page of a listing that holds no key and says that more pages follow, from ``token``."""
    return {**EMPTY_ANSWER, "IsTruncated": True, "NextContinuationToken": token}


def holding(key: str) -> dict[str, Any]:
    return {**EMPTY_ANSWER, "KeyCount": 1, "Contents": [{"Key": key}]}


class ProbeListingPages(unittest.TestCase):
    """Fix round 6 item 2 and rule S5: a probe listing is read to its terminal page, following each continuation token, and every page is whole. A page that
    says that more pages follow was taken for the whole listing, so a key on a later page passed the write refusal and the cleanup."""

    CASE = "the Trino workload's own access"

    def run_case(self, pages: Callable[[str], dict[str, dict[str, Any]]], *, leftover: bool = False) -> tuple[list[str], bool, AwsOfTheHost]:
        aws = AwsOfTheHost(pages=pages)
        module, proof, stack, _ = ProbeObjectOwnership().run_case(aws, leftover=leftover)
        return failed(proof.record), ProbeObjectOwnership().cleaned(module, proof, stack), aws

    def test_a_key_on_a_later_page_fails_the_write_refusal_and_the_cleanup(self) -> None:
        failures, clean, aws = self.run_case(lambda key: {"": truncated("next-page"), "next-page": holding(key)})
        self.assertIn(self.CASE, failures)
        self.assertFalse(clean)
        self.assertIn("next-page", aws.tokens)

    def test_a_listing_with_no_key_on_any_page_passes_after_its_last_page_is_read(self) -> None:
        failures, clean, aws = self.run_case(lambda key: {"": truncated("next-page"), "next-page": dict(EMPTY_ANSWER)})
        self.assertNotIn(self.CASE, failures)
        self.assertTrue(clean)
        self.assertEqual(["", "next-page"] * 2, aws.tokens)

    def test_a_page_that_is_not_whole_or_does_not_advance_fails(self) -> None:
        for label, pages in (
            ("more pages and no token", lambda key: {"": {**EMPTY_ANSWER, "IsTruncated": True}}),
            ("the same token again", lambda key: {"": truncated("next-page"), "next-page": truncated("next-page")}),
            ("no word on more pages", lambda key: {"": {name: value for name, value in EMPTY_ANSWER.items() if name != "IsTruncated"}}),
            ("a count that is not the keys'", lambda key: {"": {**EMPTY_ANSWER, "KeyCount": 0, "Contents": [{"Key": key}]}}),
            ("a key count of another type", lambda key: {"": {**EMPTY_ANSWER, "KeyCount": False}}),
        ):
            with self.subTest(page=label):
                failures, clean, _ = self.run_case(pages)
                self.assertIn(self.CASE, failures)
                self.assertFalse(clean)

    def test_a_write_refusal_passes_only_on_the_cli_s_exit_of_a_service_error_with_access_denied(self) -> None:
        """Rule S5: a refusal is the specific one, the AWS CLI's exit 254 of an error that the service answered with its AccessDenied line, never any exit
        that is not 0."""
        for code in (1, 255, 252):
            with self.subTest(code=code):
                aws = AwsOfTheHost(write_exit=code, write_error=DENIED_PUT)
                _, proof, _, _ = ProbeObjectOwnership().run_case(aws)
                self.assertIn(self.CASE, failed(proof.record))
        for label, error in (("another code", DENIED_PUT.replace("AccessDenied", "SlowDown")), ("another operation", DENIED_LIST)):
            with self.subTest(error=label):
                _, proof, _, _ = ProbeObjectOwnership().run_case(AwsOfTheHost(write_error=error))
                self.assertIn(self.CASE, failed(proof.record))
        _, proof, _, _ = ProbeObjectOwnership().run_case(AwsOfTheHost())
        self.assertNotIn(self.CASE, failed(proof.record))


class WorkloadAccessExact(unittest.TestCase):
    """Fix round 7 item 5 and rules S6 and S7: each workload's session is proved by its grants, each listing is the store's own page of the bucket, prefix
    and token asked for, and a write is refused only by the exit of a service error with its AccessDenied line."""

    SPARK, TRINO = "the Spark job's workload's own access", "the Trino workload's own access"
    RAW = "the Spark job's workload and the raw_records prefix"

    def failures(self, aws: AwsOfTheHost) -> tuple[list[str], Any, Any, Stack]:
        module, proof, stack, _ = ProbeObjectOwnership().run_case(aws)
        return failed(proof.record), module, proof, stack

    def test_the_real_forms_pass(self) -> None:
        self.assertEqual([], self.failures(AwsOfTheHost())[0])

    def test_a_session_of_another_workload_in_the_folder_fails_the_case_of_that_workload(self) -> None:
        """AIStor has no call that names the caller, so each case proves the session by the grants. The one session that no answer tells apart, trino's in the
        folder of the Spark job's workload, cannot write the proof table, which the Spark jobs of the same run do."""
        for holder, case in (("maintenance", self.SPARK), ("trino", self.TRINO)):
            for session in file_access():
                if (holder, session) not in (("maintenance", "maintenance"), ("trino", "trino"), ("maintenance", "trino")):
                    with self.subTest(folder=holder, session=session):
                        failures = self.failures(AwsOfTheHost(sessions={holder: session}))[0]
                        self.assertTrue({case, self.RAW} & set(failures) if holder == "maintenance" else case in failures, failures)

    def test_the_refused_calls_are_ones_that_another_workload_s_grants_hold(self) -> None:
        module = runner()
        for mode, prefix in (
            ("read", module.OTHER_READ),
            ("delete", module.OTHER_DELETE),
            ("write", "warehouse/raw_records"),
            ("write", "warehouse/catalog_proof"),
        ):
            holders = {name for name, access in file_access().items() if workload_storage.holds(access, mode, prefix)}
            with self.subTest(mode=mode, prefix=prefix):
                self.assertTrue(holders)
                self.assertNotIn("trino", holders)
                self.assertEqual(prefix == "warehouse/catalog_proof", "maintenance" in holders)

    def test_no_call_is_sent_when_the_tracked_grants_do_not_give_the_expected_answers(self) -> None:
        """Each expected answer comes from the grants file: a refusal of a call that no other workload holds, or that the workload itself holds, proves
        nothing, and neither does a control that the file does not grant."""
        real = file_access()
        changes: dict[str, dict[str, dict[str, list[str]]]] = {
            "the control is not granted": {"trino": {"warehouse/bronze": ["read"]}},
            "the workload may list the other prefix": {"trino": {**real["trino"], "landing": ["read"]}},
            "the workload may delete the read copies": {"maintenance": {**real["maintenance"], "records_input": ["delete"]}},
            "the workload may write the other folder": {"maintenance": {**real["maintenance"], "warehouse/raw_records": ["write"]}},
            "no other workload deletes the read copies": {"orchestrator": {**real["orchestrator"], "records_input": ["read"]}},
            "no other workload writes the loaded tables": {"records": {"records_input": ["read"]}},
            "the Spark job's workload may not write the proof table": {
                "maintenance": {name: modes for name, modes in real["maintenance"].items() if name != "warehouse/catalog_proof"}
            },
        }
        for label, change in changes.items():
            with self.subTest(label), mock.patch.object(workload_storage, "workload_grants", lambda change=change: {**real, **change}):
                aws = AwsOfTheHost()
                failures, _, proof, _ = self.failures(aws)
                self.assertEqual(([], [], 1), (aws.calls, proof.registry.entries("object"), len(failures)))
        gone = {name: access for name, access in real.items() if name != "trino"}
        with mock.patch.object(workload_storage, "workload_grants", lambda: gone):
            aws = AwsOfTheHost()
            self.assertEqual((1, []), (len(self.failures(aws)[0]), aws.calls))

    def test_a_refused_delete_counts_only_as_aistor_s_own_answer(self) -> None:
        for text in (DENIED_PUT, DENIED_DELETE.replace("AccessDenied", "NoSuchBucket"), "ssh: connection reset\n", ""):
            with self.subTest(text=text):
                self.assertEqual([self.SPARK, self.TRINO], self.failures(AwsOfTheHost(delete_error=text))[0])

    def test_a_warehouse_listing_that_is_not_s3_s_page_of_the_prefix_fails(self) -> None:
        def page(**changes: Any) -> Callable[[str, str], tuple[int, str]]:
            def answer(workload: str, prefix: str) -> tuple[int, str]:
                document = {**EMPTY_ANSWER, "Prefix": prefix, "MaxKeys": 1, "KeyCount": 1, "Contents": [{"Key": f"{prefix}a"}], **changes}
                return 0, json.dumps({name: value for name, value in document.items() if value is not None}) + "\n"

            return answer

        for label, warehouse in (
            ("nothing printed", lambda w, p: (0, "")),
            ("a blank line", lambda w, p: (0, "\n")),
            ("another bucket's page", page(Name="synthetic-other-bucket")),
            ("another prefix's page", page(Prefix="unrelated/")),
            ("no prefix", page(Prefix=None)),
            ("a key outside the prefix", page(Contents=[{"Key": "unrelated/a"}])),
            ("a count that is not the keys'", page(KeyCount=2)),
            ("a page that names a field twice", lambda w, p: (0, page()(w, p)[1].replace('"KeyCount": 1', '"KeyCount": 1, "KeyCount": 1'))),
            ("the page without its newline", lambda w, p: (0, page()(w, p)[1].removesuffix("\n"))),
        ):
            with self.subTest(listing=label):
                failures = self.failures(AwsOfTheHost(warehouse=warehouse))[0]
                self.assertEqual({self.SPARK: True, self.TRINO: True}, {case: case in failures for case in (self.SPARK, self.TRINO)})

    def test_a_probe_page_of_another_bucket_prefix_or_token_fails_the_refusal_and_the_cleanup(self) -> None:
        for label, pages in (
            ("another bucket", lambda key: {"": {**EMPTY_ANSWER, "Name": "synthetic-other-bucket"}}),
            ("another prefix", lambda key: {"": {**EMPTY_ANSWER, "Prefix": "unrelated/"}}),
            ("a later page of another token", lambda key: {"": truncated("next-page"), "next-page": {**EMPTY_ANSWER, "ContinuationToken": "other"}}),
            ("a later page that names no token", lambda key: {"": truncated("next-page"), "next-page": {**EMPTY_ANSWER, "ContinuationToken": None}}),
        ):
            with self.subTest(page=label):
                failures, clean, _ = ProbeListingPages().run_case(pages)
                self.assertIn(self.TRINO, failures)
                self.assertFalse(clean)

    def test_a_write_refused_with_another_exit_is_not_settled_as_refused(self) -> None:
        """An exit of 252 (the CLI's own parameter error) with an AccessDenied line ended the probe's creation as refused: only exit 254 is the service's."""
        aws = AwsOfTheHost(write_exit=252, write_error=DENIED_PUT)
        _, _, proof, _ = self.failures(aws)
        (entry,) = [entry for entry in proof.registry.entries("object") if entry.name == aws.put_key]
        self.assertEqual((False, True), (proof.registry.ended(entry), entry in proof.registry.unresolved()))


def job_rows(count: int) -> list[list[int]]:
    """The rows that the proof job writes for ``count`` (``spark/jobs/catalog_proof.py``: ``range(1, count + 1)`` as ``n`` and ``n * n``), in the order of
    ``ROWS_SQL`` and in the form that Trino's client gives a ``bigint``."""
    return [[n, n * n] for n in range(1, count + 1)]


def planted_rows(rows: list[list[int]]) -> list[tuple[str, list[list[Any]]]]:
    """One planted read for each row of ``rows``: its value changed, the row gone, the row twice and its cells as floats."""
    plants: list[tuple[str, list[list[Any]]]] = []
    for index, row in enumerate(rows):
        plants += [
            (f"row {index} changed", [*rows[:index], [row[0], row[1] + 1], *rows[index + 1 :]]),
            (f"row {index} gone", rows[:index] + rows[index + 1 :]),
            (f"row {index} twice", [*rows[: index + 1], row, *rows[index + 1 :]]),
            (f"row {index} as floats", [*rows[:index], [float(row[0]), float(row[1])], *rows[index + 1 :]]),
        ]
    return plants


class LaterWriteAndPlannedFailure(unittest.TestCase):
    """Fix round 7 items 6 and 8 and rule S6: the later write is judged on every row that each read holds, and the planned failure on the job's own
    specific failure. The rows of a later write with the right count and wrong values passed, and any exit with the words "planned failure" passed."""

    LATER, FAILED = "a later write to the trunk", "a job that fails after its write"

    def later(self, main: list[list[Any]], pinned: list[list[Any]]) -> bool:
        module, run, made = runner(), record(), registry()
        run.bind(made)
        # The job's answer and the merge are the gate's own, issued for this run on a stand-in Nessie (``gate_issued``).
        proof = SimpleNamespace(
            name=lambda stem: f"{stem}_{RUN_HEX}", trunk="main", record=run, merged_hash="first", registry=made,
            run_job=lambda branch, *_: (0, gate_issued.owned_branch(made, branch, {"snapshot_id": 80, "rows": 25}), 1.0),
            named_head=lambda *_: "verified", confirm_private=lambda *_: True,
            merge_into_trunk=lambda proven, *_, **__: gate_issued.confirmed_merge(made, proven.name),
            trino_rows=lambda name: main if name == "lake" else pinned, trino_snapshot=lambda *_: 11, table_snapshot=lambda *_: 80,
        )  # fmt: skip
        module.Proof.later_write(proof, {"rows": 3, "snapshot_id": 11})
        return self.LATER not in failed(run)

    def test_the_later_write_passes_on_the_job_s_rows_and_fails_on_each_planted_row(self) -> None:
        self.assertTrue(self.later(job_rows(25), job_rows(3)))
        for label, main in planted_rows(job_rows(25)):
            with self.subTest(read="main", plant=label):
                self.assertFalse(self.later(main, job_rows(3)))
        for label, pinned in planted_rows(job_rows(3)):
            with self.subTest(read="the tag", plant=label):
                self.assertFalse(self.later(job_rows(25), pinned))

    def planned_failure(self) -> tuple[int, str]:
        """The proof job's ``--fail-after-write`` through the service's launcher (``spark.launcher``), with Nessie and Spark stood in: the exit code and the
        error stream that the launcher gives for the exception that the job raises."""
        created: list[str] = []
        nessie = SimpleNamespace(config=lambda: None, create_branch=lambda *_: created.append("branch"))
        error = io.StringIO()
        with (
            mock.patch("scripts.stack.nessie.NessieClient", lambda *_: nessie),
            mock.patch("spark.session.build_session", lambda *_: mock.MagicMock()),
            mock.patch("spark.session.start_deadline"),
            mock.patch.dict("os.environ", {"NESSIE_URI": "http://nessie.invalid:19120/api/v2", "SPARK_WORKLOAD": "maintenance"}),
            mock.patch.object(sys, "argv", list(sys.argv)),
            contextlib.redirect_stderr(error),
        ):
            # The launcher closes the job's output: the exception that the job raises is the last row, and the launcher gives the status of that row.
            code = launcher.main(["catalog_proof", "--branch", "proof_failed", "--rows", "7", "--fail-after-write"])
        return code, error.getvalue()

    def failed_job(self, code: int, err: str) -> bool:
        module, run = runner(), record()
        proof = SimpleNamespace(
            name=lambda stem: stem, trunk="main", record=run, nessie=SimpleNamespace(reference=lambda *_: SimpleNamespace(hash="first")),
            entries=lambda *_: [module.TABLE], run_job=lambda branch, rows, *_: (code, module.job_answer(code, "", err, branch, rows), 1.0),
        )  # fmt: skip
        module.Proof.failed_job(proof)
        return self.FAILED not in failed(run)

    def test_the_planned_failure_passes_on_the_job_s_own_failure_and_fails_on_any_other(self) -> None:
        code, err = self.planned_failure()
        self.assertTrue(self.failed_job(code, err))
        last = err.splitlines()[-1]
        for label, planted in (
            ("exit 2", (2, err)),
            ("another exception with the words", (1, err.replace(last, "RuntimeError: unplanned failure after the write: planned failure"))),
            ("the words in another line", (1, err.replace(last, f"{last} and more"))),
            ("no exception line", (1, err.replace(last + "\n", ""))),
            ("an unplanned failure", (2, "synthetic unplanned failure\n")),
            ("the row of another failure", (1, CREATED + results.line("exited_1"))),
            ("a traceback before the row", (1, err.replace(last, f"Traceback (most recent call last):\n{last}"))),
            ("no row that it made its branch", (1, results.line("planned_failure_after_the_write"))),
        ):
            with self.subTest(failure=label):
                self.assertFalse(self.failed_job(*planted))


class DeployedImage(unittest.TestCase):
    """Fix round 6 item 5 and rule S5: the deployed stack's Spark image counts as on the host only when its inspection exits 0 and prints exactly one image
    ID, and the rendered settings hold both engines' services."""

    def ready(self, inspected: tuple[int, str], config: str | None = None) -> bool:
        module = runner()
        location = "s3://synthetic/warehouse/"
        run = record()

        def docker(*arguments: str, timeout: float = 0) -> tuple[int, str]:
            return inspected if arguments[:2] == ("image", "inspect") else (1, "")

        stack = SimpleNamespace(
            health=lambda service: "healthy",
            docker=docker,
            docker_out=docker,
            compose_out=lambda *arguments, **_: (0, rendered_config(location, location) if config is None else config),
        )
        with (
            mock.patch.object(module, "configured_warehouse_location", return_value=location),
            mock.patch.object(module, "committed_reference", return_value=PINNED_SPARK),
        ):
            return bool(module.deployed_ready(stack, run))

    def test_an_inspection_with_one_image_id_passes(self) -> None:
        self.assertTrue(self.ready((0, "sha256:" + "e" * 64 + "\n")))

    def test_an_inspection_that_exits_0_without_exactly_one_image_id_fails(self) -> None:
        for label, printed in (
            ("nothing", ""),
            ("a blank line", "\n"),
            ("an ID cut short", "sha256:" + "e" * 63 + "\n"),
            ("two IDs", ("sha256:" + "e" * 64 + "\n") * 2),
            ("another text", "Error: No such image\n"),
        ):
            with self.subTest(printed=label):
                self.assertFalse(self.ready((0, printed)))


class UnresolvedEnds(unittest.TestCase):
    """What a passing host run ends without making leaves nothing unresolved; an end that is not known does."""

    def test_the_refused_writes_of_the_workload_cases_and_their_aws_containers_leave_nothing_unresolved(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(aws=AwsOfTheHost()))
        workload_cases(module, proof)
        self.assertEqual([], failed(proof.record))
        self.assertEqual([], [entry.name for entry in proof.registry.unresolved()])

    def test_an_aws_container_whose_connection_was_lost_stays_unresolved(self) -> None:
        module = runner()
        proof = proof_of(module, Stack(aws=lambda _: (255, "", "TimeoutExpired")))
        module.workload_aws(proof.stack, proof.registry, "trino", "s3api", "list-buckets")
        self.assertEqual(["container"], [entry.kind for entry in proof.registry.unresolved()])

    def test_an_aws_container_is_marked_before_it_runs_so_that_the_host_teardown_removes_a_survivor_of_a_lost_answer(self) -> None:
        module = runner()
        marked: list[bool] = []
        engine = Engine()

        def lost(words: list[str]) -> tuple[int, str, str]:
            # The host's engine made the container and still holds it, with the run's name and label, when the connection is lost.
            name = words[words.index("--name") + 1]
            engine.add("container", name, words[words.index("--label") + 1], running=True)
            marked.append(proof.registry.sent(proof.registry.entries("container")[-1]))
            return module.AMBIGUOUS_EXIT, "", "TimeoutExpired"

        proof = proof_of(module, Stack(aws=lost))
        module.workload_aws(proof.stack, proof.registry, "trino", "s3api", "list-buckets")
        (entry,) = proof.registry.entries("container")
        self.assertEqual([True], marked)
        cleaner = run_registry.Cleaner(proof.registry, engine)
        cleaner.settle_launched()
        self.assertTrue(proof.registry.owns(entry))
        self.assertTrue(cleaner.remove(entry))
        self.assertEqual({}, engine.held)

    def test_a_probe_listing_of_the_read_back_whose_answer_is_lost_leaves_no_container_after_the_cleanup_verdict(self) -> None:
        module = runner()
        engine = Engine()
        launched: list[str] = []

        def host(arguments: tuple[str, ...]) -> tuple[int, str, str]:
            if arguments[0] != "run":
                code, out = engine(list(arguments))
                return code, out, ""
            # The host's engine made the listing's container, which still runs with the run's name and label, when the connection is lost.
            name = arguments[arguments.index("--name") + 1]
            engine.add("container", name, arguments[arguments.index("--label") + 1], running=True)
            launched.append(name)
            return module.AMBIGUOUS_EXIT, "", "ssh: connection reset\n"

        stack = Stack(aws=host)
        proof = proof_of(module, stack)
        key = f"warehouse/catalog_proof/trino_write_probe_{RUN_HEX}"
        entry = proof.registry.add("object", key)
        # The bucket refused the probe write and the gate's listings show no new version: the run made nothing (``refused_write``).
        refused_write(proof.registry, entry)
        stack.probes[key] = SimpleNamespace(entry=entry, workload="trino", bucket=BUCKET)
        self.assertFalse(module.host_cleaner(proof.registry, stack).read_back())
        (name,) = launched
        self.assertIn(name, engine.removed())
        self.assertEqual({}, engine.held)

    def read_back_with_probe(self, how: str) -> tuple[bool, list[str], Engine]:
        """The host read-back whose one probe listing ``how`` ends: ``raised`` raises after the engine made its container, ``late`` loses its answer and the
        engine makes its container only at the first listing by the run's label, after the exact-name reads. Returns the verdict, the launched names and the
        engine."""
        module = runner()
        engine = Engine()
        launched: list[tuple[str, str]] = []
        labelled_listings: list[str] = []

        def host(arguments: tuple[str, ...]) -> tuple[int, str, str]:
            words = list(arguments)
            if words[0] == "run":
                name, label = words[words.index("--name") + 1], words[words.index("--label") + 1]
                launched.append((name, label))
                if how == "raised":
                    engine.add("container", name, label, running=True)
                    raise OSError("synthetic read error after the launch")
                return module.AMBIGUOUS_EXIT, "", "synthetic connection ended\n"
            if launched and words[0] == "ps" and f"label={launched[0][1]}" in words:
                labelled_listings.append(launched[0][0])
                if len(labelled_listings) == 1:
                    engine.add("container", *launched[0], running=True)
            code, out = engine(words)
            return code, out, ""

        stack = Stack(aws=host)
        proof = proof_of(module, stack)
        key = f"warehouse/catalog_proof/trino_write_probe_{RUN_HEX}"
        entry = proof.registry.add("object", key)
        # The bucket refused the probe write and the gate's listings show no new version: the run made nothing (``refused_write``).
        refused_write(proof.registry, entry)
        stack.probes[key] = SimpleNamespace(entry=entry, workload="trino", bucket=BUCKET)
        verdict = module.host_cleaner(proof.registry, stack).read_back()
        return verdict, [name for name, _ in launched], engine

    def test_a_read_back_container_that_a_raised_read_or_a_late_create_leaves_is_settled_before_the_verdict(self) -> None:
        """Fix round 6 item 7: a read-back's probe container survived when the call raised after the launch, or when the engine made it after the exact-name
        reads of the settlement; the read-back settles after any exception and reads again after the last launch."""
        for how in ("raised", "late"):
            with self.subTest(how=how):
                verdict, launched, engine = self.read_back_with_probe(how)
                self.assertFalse(verdict)
                self.assertEqual(1, len(launched))
                self.assertIn(launched[0], engine.removed())
                self.assertEqual({}, engine.held)

    def test_an_aws_container_whose_client_a_signal_ended_stays_unresolved(self) -> None:
        module = runner()
        for code in (-15, -9, -2):
            with self.subTest(code=code):
                proof = proof_of(module, Stack(aws=lambda _, code=code: (code, "", "")))
                module.workload_aws(proof.stack, proof.registry, "trino", "s3api", "list-buckets")
                self.assertEqual(["container"], [entry.kind for entry in proof.registry.unresolved()], "a signal exit ended the creation")
                self.assertFalse(proof.registry.ended(proof.registry.entries("container")[0]))

    def test_a_job_that_came_back_without_its_branch_leaves_it_resolved_and_a_lost_one_does_not(self) -> None:
        module = runner()
        lost = [f"proof_noroute_{RUN_HEX}"]
        for code, left in ((1, []), (124, []), (255, lost), (-15, lost), (-9, lost)):
            with self.subTest(code=code):
                # A job that came back ended its error output with the row of its exit code; a lost answer has none.
                err = results.line(results.BY_STATUS[code]) if code in results.BY_STATUS else ""
                proof = proof_of(module, Stack(jobs=lambda *_, code=code, err=err: (code, "", err, 1.0)))
                proof.launch(proof.name("proof_noroute"), 3)
                self.assertEqual(left, [entry.name for entry in proof.registry.unresolved()])
                self.assertFalse(proof.registry.owns(proof.registry.entries("branch")[0]))


class TrinoWorkloadWrite(unittest.TestCase):
    def run_case(self, aws: AwsOfTheHost, *, leftover: bool = False) -> tuple[Any, Stack]:
        module = runner()
        stack = Stack(aws=aws)
        proof = proof_of(module, stack)
        if leftover:
            aws.bucket.add(f"warehouse/catalog_proof/trino_write_probe_{proof.suffix}")
        workload_cases(module, proof)
        return proof.record, stack

    def test_the_cli_would_refuse_the_old_body_before_sending(self) -> None:
        self.assertEqual(AwsOfTheHost().shell("aws s3api put-object --bucket b --key k --body /dev/null", "trino")[0], 252)

    def test_the_write_is_made_from_a_regular_file_inside_the_container_and_refused_by_the_bucket(self) -> None:
        run, stack = self.run_case(AwsOfTheHost())
        self.assertEqual(failed(run), [])
        write = next(call for call in stack.docker_calls if "put-object" in " ".join(call))
        self.assertNotIn("/dev/null", " ".join(write))
        self.assertIn("--entrypoint", write)
        observed = observation(run, "the Trino workload's own access").observed
        self.assertIn("write exit code: 254", observed)
        self.assertIn("refusal is AccessDenied: True", observed)

    def test_the_probe_key_that_is_listed_is_the_key_that_was_written(self) -> None:
        aws = AwsOfTheHost()
        run, _ = self.run_case(aws)
        self.assertTrue(aws.put_key.startswith("warehouse/catalog_proof/trino_write_probe_"))
        self.assertEqual(aws.listed_keys, [aws.put_key])
        self.assertIn("probe key absent: True", observation(run, "the Trino workload's own access").observed)

    def test_an_answer_with_the_key_count_0_and_no_contents_is_absent(self) -> None:
        run, _ = self.run_case(AwsOfTheHost())
        self.assertEqual(failed(run), [])
        self.assertIn("probe key absent: True", observation(run, "the Trino workload's own access").observed)

    def test_an_answer_that_does_not_say_that_nothing_is_there_is_not_absent(self) -> None:
        without = {name: value for name, value in EMPTY_ANSWER.items() if name != "KeyCount"}
        answers: tuple[tuple[str, dict[str, Any]], ...] = (
            ("no KeyCount", without),
            ("no field at all", {}),
            ("a count of 1", {**EMPTY_ANSWER, "KeyCount": 1}),
            ("a count of 0 with an entry", {**EMPTY_ANSWER, "Contents": [{"Key": "k"}]}),
            ("a count of 0 with an empty list of entries", {**EMPTY_ANSWER, "Contents": []}),
        )
        for label, answer in answers:
            with self.subTest(label):
                run, _ = self.run_case(AwsOfTheHost(empty_listing=answer))
                self.assertEqual(failed(run), ["the Trino workload's own access"])
                self.assertIn("probe key absent: False", observation(run, "the Trino workload's own access").observed)

    def test_a_printed_text_that_is_not_that_one_document_is_not_absent(self) -> None:
        empty = json.dumps(EMPTY_ANSWER)
        for text in (
            "0\n",
            "None\n",
            "\n",
            "[]\n",
            "null\n",
            '{"KeyCount": "0"}\n',
            '{"KeyCount": false}\n',
            '{"KeyCount": 0.0}\n',
            '{"KeyCount": null}\n',
            '{"KeyCount": 1, "KeyCount": 0}\n',
            empty + "\n" + empty + "\n",
            "warning\n" + empty + "\n",
        ):
            with self.subTest(text=text):
                run, _ = self.run_case(AwsOfTheHost(printed=text))
                self.assertEqual(failed(run), ["the Trino workload's own access"])
                self.assertIn("probe key absent: False", observation(run, "the Trino workload's own access").observed)

    def test_a_probe_listing_that_fails_is_not_absent_whatever_it_printed(self) -> None:
        for code in (1, 254, 255, -15):
            with self.subTest(code=code):
                run, _ = self.run_case(AwsOfTheHost(listing_exit=code))
                self.assertEqual(failed(run), ["the Trino workload's own access"])
                self.assertIn("probe key absent: False", observation(run, "the Trino workload's own access").observed)

    def test_a_probe_listing_that_is_an_error_is_not_absent(self) -> None:
        run, _ = self.run_case(AwsOfTheHost(printed=DENIED_LIST))
        self.assertEqual(failed(run), ["the Trino workload's own access"])

    def test_the_probe_key_that_exists_is_not_absent(self) -> None:
        run, _ = self.run_case(AwsOfTheHost(), leftover=True)
        self.assertEqual(failed(run), ["the Trino workload's own access"])

    def test_each_call_mounts_the_folder_of_its_own_workload(self) -> None:
        aws = AwsOfTheHost()
        self.run_case(aws)
        self.assertEqual(
            aws.calls,
            [
                ("maintenance", "warehouse list"),
                ("maintenance", "other list"),
                ("maintenance", "delete elsewhere"),
                ("maintenance", "version list"),
                ("maintenance", "put"),
                ("maintenance", "version list"),
                ("maintenance", "probe list"),
                ("trino", "warehouse list"),
                ("trino", "other list"),
                ("trino", "delete elsewhere"),
                ("trino", "version list"),
                ("trino", "put"),
                ("trino", "version list"),
                ("trino", "probe list"),
            ],
        )

    def test_the_case_fails_when_the_write_is_accepted(self) -> None:
        run, _ = self.run_case(AwsOfTheHost(accept_write=True))
        self.assertEqual(failed(run), ["the Trino workload's own access"])

    def test_the_case_fails_when_the_probe_key_exists_after_a_refusal(self) -> None:
        run, _ = self.run_case(AwsOfTheHost(), leftover=True)
        self.assertEqual(failed(run), ["the Trino workload's own access"])
        self.assertIn("probe key absent: False", observation(run, "the Trino workload's own access").observed)

    def test_a_warning_of_ssh_on_the_error_output_changes_no_answer(self) -> None:
        run, _ = self.run_case(AwsOfTheHost(warning="Warning: Permanently added '100.64.0.9' (ED25519) to the list of known hosts.\n"))
        self.assertEqual(failed(run), [])
        self.assertIn("probe key absent: True", observation(run, "the Trino workload's own access").observed)

    def test_a_refusal_with_another_code_does_not_pass_for_another_workload_s_prefix(self) -> None:
        for text in (
            "An error occurred (InvalidRequest) when calling the ListObjectsV2 operation: AccessDenied was the cause\n",
            "An error occurred (AccessDenied) when calling the GetObject operation: Access Denied\n",
            "An error occurred (AccessDeniedException) when calling the ListObjectsV2 operation: x\n",
            "AccessDenied\n",
        ):
            with self.subTest(text=text):
                run, _ = self.run_case(AwsOfTheHost(other_error=text))
                self.assertEqual(failed(run), ["the Spark job's workload's own access", "the Trino workload's own access"])

    def test_a_refusal_with_another_code_does_not_pass_for_the_trino_write(self) -> None:
        for text in (
            "An error occurred (InvalidRequest) when calling the PutObject operation: AccessDenied was the cause\n",
            "An error occurred (AccessDenied) when calling the DeleteObject operation: Access Denied\n",
            "An error occurred (AccessDeniedException) when calling the PutObject operation: x\n",
            "AccessDenied\n",
        ):
            with self.subTest(text=text):
                run, _ = self.run_case(AwsOfTheHost(write_error=text))
                self.assertEqual(failed(run), ["the Trino workload's own access"])
                self.assertIn("refusal is AccessDenied: False", observation(run, "the Trino workload's own access").observed)

    def test_the_refusal_on_the_standard_output_does_not_pass(self) -> None:
        class OnStdout(AwsOfTheHost):
            def cli(self, after: list[str], workload: str) -> tuple[int, str, str]:
                code, out, err = super().cli(after, workload)
                return code, out + err, ""

        run, _ = self.run_case(OnStdout())
        self.assertEqual(failed(run), ["the Spark job's workload's own access", "the Trino workload's own access"])

    def test_the_observation_holds_exit_codes_and_flags_only(self) -> None:
        run, _ = self.run_case(AwsOfTheHost())
        observed = observation(run, "the Trino workload's own access").observed
        self.assertNotIn("probe_", observed)
        self.assertNotIn(BUCKET, observed)
        self.assertRegex(
            observed,
            r"^warehouse page whole: (True|False), refusal is AccessDenied: (True|False), probe key absent: (True|False), "
            r"list refusal is AccessDenied: (True|False), delete refusal is AccessDenied: (True|False), "
            r"list exit code: \d+, write exit code: \d+, landing list exit code: \d+, delete exit code: \d+$",
        )


JOB_LINE = "Nessie refused the branch: the reference or its content changed (a conflict)"


class SecondJobOnTheSameBranch(unittest.TestCase):
    """The job's refusal of a branch that exists is one fixed line of its own: ``<job>: <fixed text>``, and the case asks for exactly that line."""

    def case(self, module: ModuleType, code: int, err: str, *, moved: bool = False) -> Any:
        nessie = HostNessie()
        trunk = module.start_private_trunk(proof_of(module, Stack(), HostTrino(), nessie))
        branch = nessie.create_branch("proof_b", trunk.name)
        at = branch.hash
        if moved:
            nessie.commit(branch.name, branch.hash, "write", [module.put_namespace("x")])
        proof = proof_of(module, Stack(lambda arguments, environment: (code, "", err, 1.0)), HostTrino(), nessie)
        proof.second_job("proof_b", {"branch_hash": at})
        return proof.record

    def test_the_fixed_line_of_the_job_passes_only_as_its_whole_reply_with_no_other_line(self) -> None:
        module = runner()
        name = spark_name(module)
        self.assertEqual(failed(self.case(module, 1, f"{name}: {JOB_LINE}\n")), [])
        for err in (f"{name}: {JOB_LINE}\nmore noise\n", f"{name}: {JOB_LINE}", f"WARNING: noise\n{name}: {JOB_LINE}\n"):
            with self.subTest(err=err):
                self.assertEqual(failed(self.case(module, 1, err)), ["a second job on the same branch"])

    def test_any_line_after_the_fixed_line_makes_the_refusal_unproved(self) -> None:
        # Fix round 10 item 3, rule S8: the refusal line closes the job's error output; a line after it, the job's or not, is no proved refusal.
        module = runner()
        name = spark_name(module)
        for tail in ("more noise\n", "unexpected follow-on\n", "\n", f"{name}: {JOB_LINE}\n"):
            with self.subTest(tail=tail):
                self.assertEqual(failed(self.case(module, 1, f"WARNING: noise\n{name}: {JOB_LINE}\n{tail}")), ["a second job on the same branch"])
        # Fix round 8 class search: the line without its newline was cut, so it is no line of the job.
        for err in (f"{name}: {JOB_LINE}", f"{name}: {JOB_LINE}\nmore noise"):
            with self.subTest(err=err):
                self.assertEqual(failed(self.case(module, 1, err)), ["a second job on the same branch"])

    def test_the_fixed_line_said_twice_or_beside_another_line_of_the_job_does_not_pass(self) -> None:
        # Fix round 9, rule S8: the job's own lines are exactly its one refusal line; a repeated line or another line of the job makes the read unproved.
        module = runner()
        name = spark_name(module)
        for err in (f"{name}: {JOB_LINE}\n{name}: {JOB_LINE}\n", f"{name}: {JOB_LINE}\n{name}: cannot work with Nessie: boom\n"):
            with self.subTest(err=err):
                self.assertEqual(failed(self.case(module, 1, err)), ["a second job on the same branch"])

    def test_the_old_text_that_names_the_branch_does_not_pass(self) -> None:
        module = runner()
        name = spark_name(module)
        run = self.case(module, 1, f"{name}: Nessie refused the branch proof_b: Nessie refused the reference\n")
        self.assertEqual(failed(run), ["a second job on the same branch"])

    def test_another_line_does_not_pass(self) -> None:
        module = runner()
        name = spark_name(module)
        for err in (
            "",
            f"{name}: cannot work with Nessie: boom\n",
            f"table_checks: {JOB_LINE}\n",
            f"{JOB_LINE}\n",
            f"{name}: {JOB_LINE} extra\n",
            f"{name}: {JOB_LINE.replace('(a conflict)', '(conflict)')}\n",
            f"{name}: {JOB_LINE.lower()}\n",
            f"at x: {name}: {JOB_LINE}\n",
            f" {name}: {JOB_LINE}\n",
            f"{name}: Nessie refused the branch proof_b\n",
        ):
            with self.subTest(err=err):
                self.assertEqual(failed(self.case(module, 1, err)), ["a second job on the same branch"])

    def test_another_exit_code_or_a_moved_branch_does_not_pass(self) -> None:
        module = runner()
        line = f"{spark_name(module)}: {JOB_LINE}\n"
        for code in (0, 2, 124):
            with self.subTest(code=code):
                self.assertEqual(failed(self.case(module, code, line)), ["a second job on the same branch"])
        self.assertEqual(failed(self.case(module, 1, line, moved=True)), ["a second job on the same branch"])

    def test_the_text_is_the_one_that_the_job_source_holds_when_the_checkout_holds_the_fixed_text(self) -> None:
        module = runner()
        nessie_source = (ROOT / "scripts" / "stack" / "nessie.py").read_text()
        found = re.search(r'^CONFLICT_TEXT = "(.+)"$', nessie_source, re.MULTILINE)
        if found is None:
            self.skipTest("this checkout's job still names the branch: the fixed text is in the integration branch")
        self.assertEqual(results.line(module.CONFLICT_ROW), f"{spark_name(module)}: {found.group(1)}\n")
        self.assertEqual(found.group(1), JOB_LINE)


class MainAndLaterWrite(unittest.TestCase):
    def reading(self, module: ModuleType, trunk: str, *, move_main: bool = False) -> tuple[Any, HostNessie]:
        nessie = HostNessie()
        proof = proof_of(module, Stack(), HostTrino(rows=10), nessie, trunk=trunk)
        proof.main_start = nessie.reference("main").hash
        if move_main:
            first = nessie.create_branch("other", "main")
            nessie.commit(first.name, first.hash, "write", [module.put_namespace("x")])
            nessie.references["main"] = nessie.references["other"]
        proof.table_snapshot = lambda reference: 7
        return proof, nessie

    def read(self, proof: Any) -> None:
        proof.read_at_tag("tag", {"rows": 10, "snapshot_id": 7})

    def test_the_host_reads_main_as_unchanged_and_never_substitutes_the_rows_it_wrote(self) -> None:
        module = runner()
        proof, _ = self.reading(module, TRUNK)
        self.read(proof)
        self.assertEqual(failed(proof.record), [])
        case = observation(proof.record, "main is unchanged")
        self.assertIn("main unchanged: True", case.observed)
        self.assertNotIn("the table on main", [item.case for item in proof.record.observations])

    def test_the_host_fails_when_main_moved_during_the_run(self) -> None:
        module = runner()
        proof, _ = self.reading(module, TRUNK, move_main=True)
        self.read(proof)
        self.assertEqual(failed(proof.record), ["main is unchanged"])
        self.assertIn("main unchanged: False", observation(proof.record, "main is unchanged").observed)

    def test_the_local_mode_still_reads_the_table_on_main(self) -> None:
        module = runner()
        nessie = HostNessie()
        proof = proof_of(module, Stack(), HostTrino(rows=10), nessie, trunk="main")
        proof.table_snapshot = lambda reference: 7
        trino = proof.trino
        trino.query = lambda sql: [[7]] if "snapshot_id" in sql else [[n, n * n] for n in range(1, 11)] if "SELECT n" in sql else [["numbers"]]
        self.read(proof)
        cases = [item.case for item in proof.record.observations]
        self.assertIn("the table on main", cases)
        self.assertNotIn("main is unchanged", cases)

    def later(self, module: ModuleType, rows: int, trunk: str = TRUNK) -> Any:
        nessie = HostNessie()
        module.start_private_trunk(proof_of(module, Stack(), HostTrino(), nessie, trunk=trunk))

        def jobs(arguments: list[str], environment: dict[str, str] | None) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            made = nessie.create_branch(branch, trunk)
            nessie.commit(branch, made.hash, "write", [module.put_namespace("x", branch)])
            written = nessie.reference(branch).hash
            return 0, "RESULT " + json.dumps(job_reply(branch, rows, 22, {"branch_hash": written})) + "\n", CREATED + results.line("exited_0"), 1.0

        stack = Stack(jobs)
        vars(stack)["read_branch"] = lambda *_: (0, 'BRANCH {"rows_match": true, "snapshot_id": 22}\n', "", 1.0)
        proof = proof_of(module, stack, HostTrino(rows=10), nessie, trunk=trunk)
        proof.merged_hash = "1" * 64
        proof.table_snapshot = lambda reference: 22
        proof.trino_snapshot = lambda catalog: 7
        proof.later_write({"rows": 10, "snapshot_id": 7})
        return proof

    def test_a_later_write_off_main_takes_its_row_count_from_the_job_result_and_says_so(self) -> None:
        module = runner()
        proof = self.later(module, 25)
        self.assertEqual(failed(proof.record), [])
        observed = observation(proof.record, "a later write to the trunk").observed
        self.assertIn("trunk rows of the later write: True, trunk rows read through Trino: False", observed)

    def test_the_host_fails_and_merges_nothing_when_the_job_reports_another_count(self) -> None:
        module = runner()
        proof = self.later(module, 24)
        self.assertEqual(failed(proof.record), ["the reply of a job", "later write"])
        self.assertNotIn("a later write to the trunk", [item.case for item in proof.record.observations])


def host_run() -> Any:
    """The parts of a minimal run that the host mode reads."""
    return SimpleNamespace(record=record(), registry=registry(), token=RUN_HEX)


def patched(module: ModuleType, nessie: Any) -> Any:
    return mock.patch.multiple(
        module,
        committed_reference=lambda name: PINNED_SPARK,
        load_configuration=lambda: CONFIGURATION,
        configured_warehouse_location=lambda: "s3://wh/",
        ExecNessie=lambda stack: nessie,
        ExecTrino=lambda stack: HostTrino(),
    )


class FailingSeed(unittest.TestCase):
    class Refusing(HostNessie):
        def serve_commit(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
            return self.answer(503, {"errorCode": "UNAVAILABLE", "message": "service unavailable"})

        def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            if method == "DELETE":
                name, _, at = unquote(urlsplit(target).path).rsplit("/", 1)[1].partition("@")
                kind, _ = self.references.pop(name, ("BRANCH", at))
                return self.answer(200, {"reference": {"type": kind, "name": name, "hash": at}})
            return super().send(method, target, payload)

    def test_the_trunk_is_in_the_registry_at_its_creation_head_before_its_seed_commit(self) -> None:
        module = runner()
        client = self.Refusing()
        proof = proof_of(module, Stack(), HostTrino(), client)
        with self.assertRaises(NessieError):
            module.start_private_trunk(proof)
        self.assertEqual([TRUNK], [entry.name for entry in proof.registry.entries("branch")])
        self.assertEqual(client.head(TRUNK), proof.registry.hash_of(proof.entries_by_name[TRUNK]))

    def test_the_host_mode_removes_a_trunk_whose_seed_answers_503_and_leaves_main_as_it_was(self) -> None:
        module = runner()
        client = self.Refusing()
        main_before = client.reference("main").hash
        held = host_run()

        class HostStack(Stack):
            def health(self, service: str) -> str:
                return "healthy"

            def docker(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def docker_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def compose_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, rendered_config("s3://wh/", "s3://wh/")

        with patched(module, client), self.assertRaises(NessieError):
            module.run_host(held, HostStack())
        cleaner = run_registry.Cleaner(held.registry, lambda _: (0, ""), nessie=client)
        self.assertTrue(all([cleaner.remove(entry) for entry in held.registry.entries("branch")]) and cleaner.read_back())
        self.assertEqual([name for name in client.references if name.startswith("proof_trunk_")], [])
        self.assertEqual(client.reference("main").hash, main_before)

    def test_the_location_of_the_warehouse_is_read_from_the_standard_output_of_the_configuration(self) -> None:
        module = runner()
        held = host_run()

        class HostStack(Stack):
            def health(self, service: str) -> str:
                return "healthy"

            def docker(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def docker_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def compose_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, "{}"

            def compose_run(self, *arguments: str, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
                return 0, "warning: the location s3://wh/ is not set"

        with patched(module, HostNessie()):
            module.run_host(held, HostStack())
        self.assertEqual(failed(held.record), ["deployed stack"])

    def test_the_trunk_that_seeds_well_is_in_the_registry_once_at_its_seed_head(self) -> None:
        module = runner()
        client = HostNessie()
        proof = proof_of(module, Stack(), HostTrino(), client)
        module.start_private_trunk(proof)
        self.assertEqual([TRUNK], [entry.name for entry in proof.registry.entries("branch")])
        self.assertEqual(client.head(TRUNK), proof.registry.hash_of(proof.entries_by_name[TRUNK]))

    def test_the_host_mode_records_the_hash_of_main_before_it_makes_the_trunk(self) -> None:
        runner()
        source = ast.parse((E2E / "catalog_proof.py").read_text())
        host = next(item for item in source.body if isinstance(item, ast.FunctionDef) and item.name == "run_host")
        lines = {
            "start": next(node.lineno for node in ast.walk(host) if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "proof.main_start"),
            "trunk": next(node.lineno for node in ast.walk(host) if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "start_private_trunk"),
        }
        self.assertLess(lines["start"], lines["trunk"])


class UncheckedReplies(unittest.TestCase):
    def test_the_user_that_a_failed_read_printed_is_not_trino_s_user(self) -> None:
        module = runner()
        stack = Stack()
        stack.docker_out = lambda *_, **__: (0, "1")  # type: ignore[method-assign]
        stack.target = SimpleNamespace(run=lambda *_, **__: (1, f"{module.TRINO_UID}\n", "Error: No such container"))
        proof = proof_of(module, stack)
        proof.limits_and_users({"uid": module.SPARK_UID})
        users = observation(proof.record, "numeric users")
        self.assertEqual((False, False), (users.passed, users.values["flags"]["Trino's user as expected"]))


class LimitsFileRead(unittest.TestCase):
    def test_a_limits_file_that_was_not_read_whole_is_not_written_back_and_fails_the_case(self) -> None:
        module = runner()
        written: list[str] = []
        stack = Stack()
        stack.target = SimpleNamespace(run=lambda *_, **__: (1, "MEM_LIMIT_", "cat: read error"), write_text=lambda path, text: written.append(text))
        proof = proof_of(module, stack)
        proof.too_small_limit("limits.env")
        self.assertEqual([], written)
        self.assertEqual([], stack.job_calls)
        self.assertEqual(["a limit too small for any job"], failed(proof.record))


class WarehouseSettings(unittest.TestCase):
    """The host mode reads the warehouse location that Compose renders for Trino and for Spark, from a read that succeeded, and compares both."""

    def locations(self, code: int, output: str) -> Any:
        module = runner()
        calls: list[tuple[str, ...]] = []

        def compose_out(*arguments: str, timeout: float = 0) -> tuple[int, str]:
            calls.append(arguments)
            return code, output

        found = module.engine_locations(SimpleNamespace(compose_out=compose_out))
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][:4], ("--profile", "lake", "--profile", "batch_maintenance"))
        self.assertIn("config", calls[0])
        return found

    def test_the_settings_of_both_engines_are_read_from_a_read_that_exited_0(self) -> None:
        self.assertEqual(self.locations(0, rendered_config("s3://a/", "s3://b/")), {"trino": "s3://a/", SERVICE: "s3://b/"})

    def test_a_read_that_failed_is_a_failure_whatever_it_printed(self) -> None:
        unread = runner().Unread
        for code in (1, 255):
            with self.subTest(code=code):
                self.assertIsInstance(self.locations(code, rendered_config("s3://wh/", "s3://wh/")), unread)

    def test_an_empty_or_unparseable_or_incomplete_document_is_a_failure(self) -> None:
        unread = runner().Unread
        for text in ("", "not json", "[]", "{}", '{"services": {}}', rendered_config(None, "s3://wh/"), rendered_config("s3://wh/", None), '{"services": 1}'):
            with self.subTest(text=text):
                self.assertIsInstance(self.locations(0, text), unread)

    def run_host(self, trino: str | None, spark: str | None, code: int = 0, text: str | None = None) -> Any:
        module = runner()
        held = host_run()

        class HostStack(Stack):
            def health(self, service: str) -> str:
                return "healthy"

            def docker(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def docker_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return 0, IMAGE_ID

            def compose_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                return code, rendered_config(trino, spark) if text is None else text

        class Refusing(HostNessie):
            def reference(self, name: str, *args: Any, **keywords: Any) -> Any:
                raise NessieError("stop after the setup case")

        with patched(module, Refusing()), contextlib.suppress(NessieError):
            module.run_host(held, HostStack())
        return held.record

    def test_both_engines_on_the_project_location_pass_the_setup_case(self) -> None:
        run = self.run_host("s3://wh/", "s3://wh/")
        self.assertEqual(failed(run), [])

    def test_a_read_that_failed_fails_the_setup_case_although_it_printed_the_location(self) -> None:
        run = self.run_host("s3://wh/", "s3://wh/", code=255)
        self.assertEqual(failed(run), ["deployed stack"])

    def test_an_engine_on_another_location_fails_the_setup_case(self) -> None:
        for trino, spark in (("s3://wh/", "s3://other/"), ("s3://other/", "s3://wh/"), ("s3://wh/", "s3://wh"), ("s3://wh/", "")):
            with self.subTest(trino=trino, spark=spark):
                self.assertEqual(failed(self.run_host(trino, spark)), ["deployed stack"])

    def test_an_engine_with_no_setting_fails_the_setup_case_although_the_location_is_in_the_text(self) -> None:
        self.assertEqual(failed(self.run_host("s3://wh/", None)), ["deployed stack"])
        text = json.dumps({"services": {"trino": {"environment": {"WAREHOUSE_LOCATION": "s3://wh/"}}, SERVICE: {"labels": {"x": "s3://wh/"}}}})
        self.assertEqual(failed(self.run_host("s3://wh/", "s3://wh/", text=text)), ["deployed stack"])

    def test_the_observation_shows_flags_and_no_location(self) -> None:
        run = self.run_host("s3://wh/", "s3://other/")
        observed = observation(run, "deployed stack").observed
        self.assertNotIn("s3://", observed)
        self.assertNotIn("other", observed)

    def test_running_services_that_cannot_be_listed_is_a_failure_and_not_none_running(self) -> None:
        module = runner()
        unread = module.Unread
        for code, out in ((1, ""), (255, "postgres\n")):
            with self.subTest(code=code):
                stack = SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, code=code, out=out, **k: (code, out, "")))
                self.assertIsInstance(module.running_services(stack), unread)
        stack = SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, **k: (0, "postgres\nnessie\n", "")))
        self.assertEqual(module.running_services(stack), {"postgres", "nessie"})
        stack = SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, **k: (0, "", "")))
        self.assertEqual(module.running_services(stack), set())

    def test_the_spark_job_is_stopped_only_when_the_listing_succeeded_and_does_not_name_it(self) -> None:
        module = runner()

        def stack(code: int, out: str) -> Any:
            return SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, **k: (code, out, "")))

        self.assertTrue(module.spark_stopped(stack(0, "postgres\nnessie\n")))
        self.assertTrue(module.spark_stopped(stack(0, "")))
        self.assertFalse(module.spark_stopped(stack(0, f"postgres\n{SERVICE}\n")))
        self.assertFalse(module.spark_stopped(stack(1, "")))
        self.assertFalse(module.spark_stopped(stack(255, "postgres\n")))

    def test_a_listed_name_that_is_no_service_of_the_project_is_refused_and_never_read_as_stopped(self) -> None:
        # Fix round 10 item 5, rule S8: a name cut inside the word, or any name that the project does not define, makes the listing unproved.
        module = runner()

        def stack(out: str) -> Any:
            return SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, **k: (0, out, "")))

        self.assertEqual(module.running_services(stack(f"postgres\nnessie\ntrino\n{SERVICE}\n")), {"postgres", "nessie", "trino", SERVICE})
        for out in (SERVICE[:-1] + "\n", "postgres\nanother_service\n", "postgre\n"):
            with self.subTest(out=out):
                self.assertIsInstance(module.running_services(stack(out)), module.Unread)
                self.assertFalse(module.spark_stopped(stack(out)))

    def test_the_container_of_a_service_is_one_id_and_two_ids_are_refused(self) -> None:
        # Fix round 10 item 5: a listing of one service that names two containers is no answer of which one is the service's.
        module = runner()

        def listed(out: str) -> Any:
            stack = SimpleNamespace(compose=["docker", "compose"], target=SimpleNamespace(run=lambda *a, **k: (0, out, "")))
            return module.Stack.listed_container(stack, "trino")

        self.assertEqual(listed("a" * 64 + "\n"), "a" * 64)
        self.assertEqual(listed(""), "")
        self.assertIsInstance(listed("a" * 64 + "\n" + "b" * 64 + "\n"), module.Unread)


class MemoryPreflight(unittest.TestCase):
    """The local preflight needs the limits of the run's services plus the host reserve of compose/limits.yml, from a docker info that exited 0."""

    STARTED = ("postgres", "nessie", "trino", SERVICE)

    def outcome(self, code: int, stdout: str) -> tuple[bool, Any]:
        module = runner()
        from scripts.stack.limits import load_limits

        limits = load_limits()
        needed = (sum(limits.services[name].memory_limit_mib for name in self.STARTED) + limits.host_reserve_mib) * 1024 * 1024
        run = record()
        reply = SimpleNamespace(returncode=code, stdout=stdout, stderr="")
        with mock.patch.object(module, "run_command", lambda *args, **kwargs: reply):
            held = module.preflight(run, self.STARTED)
        self.needed = needed
        return held, observation(run, "preflight")

    def test_docker_desktop_set_to_16_gib_passes(self) -> None:
        # Docker Desktop set to 16384 MiB reports 16746020864 bytes (15.6 GiB): above the limits plus the reserve.
        held, seen = self.outcome(0, "16746020864\n")
        self.assertTrue(held)
        self.assertTrue(seen.passed)

    def test_exactly_the_limits_plus_the_reserve_passes_and_one_byte_less_fails(self) -> None:
        self.outcome(0, "0\n")
        self.assertTrue(self.outcome(0, f"{self.needed}\n")[0])
        self.assertFalse(self.outcome(0, f"{self.needed - 1}\n")[0])

    def test_failed_or_unreadable_docker_info_fails(self) -> None:
        self.assertFalse(self.outcome(1, "99999999999\n")[0])
        self.assertFalse(self.outcome(0, "")[0])


class ProbePresenceExact(unittest.TestCase):
    """Fix round 7 item 11: a probe object is there when its exact key is in the whole listing of its prefix; another key under the prefix is not the probe."""

    def held(self, keys: list[str]) -> bool | None:
        module = runner()
        name = "probes/run/raw"
        entry = SimpleNamespace(name=name)
        stack = SimpleNamespace(probes={name: SimpleNamespace(workload="ingestion", bucket=BUCKET, entry=entry)})
        registry = SimpleNamespace(ended=lambda _: True)
        page = {"Name": BUCKET, "Prefix": name, "KeyCount": len(keys), "IsTruncated": False, **({"Contents": [{"Key": key} for key in keys]} if keys else {})}
        with mock.patch.object(module, "workload_aws", lambda *_: (0, json.dumps(page) + "\n", "")):
            held: bool | None = module.ProbeObjects(stack, registry).held(name)
            return held

    def test_only_the_probe_s_exact_key_is_the_probe(self) -> None:
        self.assertTrue(self.held(["probes/run/raw"]))
        self.assertTrue(self.held(["probes/run/raw", "probes/run/raw.copy"]))
        self.assertFalse(self.held([]))
        self.assertFalse(self.held(["probes/run/raw.copy"]))
        self.assertFalse(self.held(["probes/run/raw/inner"]))


class LateLaunchAtTheReadBack(unittest.TestCase):
    """Fix round 7 item 9: the read-back's own listing one-off lost its answer, and the engine made its container late, at any exact inspect up to the final
    settlement. The survivor with the run's exact name and label is removed and read again; it is never left running."""

    def read_back(self, appears_at: int) -> tuple[Any, Engine, tuple[str, str] | None, int]:
        module = runner()
        engine = Engine()
        launch: list[tuple[str, str]] = []
        inspects = [0]

        def host(arguments: list[str]) -> tuple[int, str, str]:
            words = list(arguments)
            if words[0] == "run":
                launch.append((words[words.index("--name") + 1], words[words.index("--label") + 1]))
                return module.AMBIGUOUS_EXIT, "", "synthetic lost connection\n"
            if launch and words[:2] == ["container", "inspect"] and words[-1] == launch[0][0]:
                inspects[0] += 1
                if inspects[0] == appears_at:
                    engine.add("container", *launch[0], running=True)
            code, text = engine(words)
            return code, text, ""

        stack = Stack(aws=host)
        proof = proof_of(module, stack)
        key = f"warehouse/catalog_proof/trino_write_probe_{RUN_HEX}"
        entry = proof.registry.add("object", key)
        refused_write(proof.registry, entry)
        stack.probes[key] = SimpleNamespace(entry=entry, workload="trino", bucket=BUCKET)
        module.host_cleaner(proof.registry, stack).read_back()
        return proof.registry, engine, launch[0] if launch else None, inspects[0]

    def test_a_late_container_of_a_lost_listing_is_removed_whenever_it_appears(self) -> None:
        for appears_at in range(1, 7):
            with self.subTest(appears_at=appears_at):
                registry, engine, launched, inspects = self.read_back(appears_at)
                self.assertIsNotNone(launched)
                if inspects < appears_at:
                    continue
                survivor = registry.entries("container")[-1]
                self.assertEqual({}, engine.held, "what the engine holds after the read-back")
                self.assertNotIn(survivor, registry.not_gone())


class HostOneOffImage(unittest.TestCase):
    """Fix round 7 item 12: the AWS CLI image of the host's workload one-offs is read on the host at setup, before any case; an absent one refuses the run
    there, named by fixed text, and nothing reaches the deployed stack."""

    def run_host(self, present_image: bool, inspected: list[str] | None = None, passed: list[str] | None = None) -> tuple[list[str], list[str], str]:
        """``inspected`` collects the images that the run read with ``docker image inspect``; ``passed`` collects the cases that the record holds as passed."""
        module = runner()
        held = host_run()
        reached: list[str] = []
        images = inspected if inspected is not None else []

        class HostStack(Stack):
            def docker_out(self, *arguments: str, timeout: float = 0) -> tuple[int, str]:
                if list(arguments[:2]) == ["image", "inspect"]:
                    images.append(arguments[-1])
                if list(arguments[:2]) == ["image", "inspect"] and arguments[-1] == module.CLI_IMAGE:
                    return (0, IMAGE_ID) if present_image else (1, "")
                return 0, IMAGE_ID

        def deployed_ready(*_: Any) -> bool:
            reached.append("deployed stack")
            return False

        printed = io.StringIO()
        with patched(module, HostNessie()), mock.patch.object(module, "deployed_ready", deployed_ready), contextlib.redirect_stderr(printed):
            module.run_host(held, HostStack())
        if passed is not None:
            passed.extend(item.case for item in held.record.observations if item.passed)
        return failed(held.record), reached, printed.getvalue()

    def test_the_cli_image_is_the_release_and_digest_that_the_dagster_image_pins(self) -> None:
        self.assertEqual(AWS_CLI_REFERENCE, runner().CLI_IMAGE)
        self.assertRegex(AWS_CLI_REFERENCE, r"@sha256:[0-9a-f]{64}$")

    def test_a_storage_call_without_aistor_s_address_never_starts(self) -> None:
        module = runner()
        aws = AwsOfTheHost()
        proof = proof_of(module, Stack(aws=aws))
        whole = workload_storage.access_words("surgical_risk", "trino")
        at = whole.index("AWS_ENDPOINT_URL_S3=http://aistor:9000")
        with (
            mock.patch.object(module, "access_words", lambda _project, _workload: [*whole[: at - 1], *whole[at + 1 :]]),
            self.assertRaises(workload_storage.StorageRefused),
        ):
            module.workload_aws(proof.stack, proof.registry, "trino", "s3api", "list-buckets")
        self.assertRaises(workload_storage.StorageRefused, module.workload_aws, proof.stack, proof.registry, "trino", "sts", "get-caller-identity")
        self.assertEqual([], aws.calls)

    def test_an_absent_cli_image_refuses_the_host_run_by_name_before_any_case(self) -> None:
        module = runner()
        failures, reached, printed = self.run_host(present_image=False)
        self.assertEqual((["every image of the run's one-off containers is on the machine that runs them"], []), (failures, reached))
        self.assertEqual(f"the AWS CLI image is not on this machine: pull it with docker pull {module.CLI_IMAGE}\n", printed)

    def test_a_present_cli_image_lets_the_host_run_go_on(self) -> None:
        """Fix round 8 item 5: the run must also have read the image and recorded the setup check as passed; a run with no setup check went on too."""
        module, inspected, passed = runner(), list[str](), list[str]()
        failures, reached, printed = self.run_host(present_image=True, inspected=inspected, passed=passed)
        self.assertEqual(([], ["deployed stack"], ""), (failures, reached, printed))
        self.assertIn(module.CLI_IMAGE, inspected)
        self.assertIn("every image of the run's one-off containers is on the machine that runs them", passed)


if __name__ == "__main__":
    unittest.main()

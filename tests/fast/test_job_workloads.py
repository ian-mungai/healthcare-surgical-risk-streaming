"""Each Spark job runs under the identity of one lake layer, and that identity reaches what the job reads and writes and nothing else.

``scripts/stack/job_workloads.py`` names the workload of each job module. The grants are in ``compose/workload_grants.json`` and the Compose services in
``compose/services``. ``JOB_TABLES`` is the design's table of what each job reads and writes (from the job's own description in ``spark/jobs``): the namespaces
of the lake, which Nessie's catalog keeps in the warehouse folder of the same name, and the object prefixes outside the warehouse. A job that runs under a
workload that cannot reach what it reads or writes fails here, and so does a grant that no job of the workload needs. The planted cases move one job to
another workload or widen one grant, and each is named.
"""

from __future__ import annotations

import copy
import json
import re
import unittest
from pathlib import Path
from typing import Any

from scripts.infra.host import PROJECT_WORKLOAD_GIDS, workload_variables
from scripts.stack.job_workloads import JOB_WORKLOADS, SERVICE_WORKLOADS, SPARK_GROUPS, JobWorkloadError, profile_of_job, service_of, workload_of
from scripts.stack.limits import load_limits
from scripts.stack.yaml_text import load_yaml
from spark.maintenance import COMPACTED_NAMESPACES

ROOT = Path(__file__).resolve().parents[2]
GRANTS = ROOT / "compose" / "workload_grants.json"
# job: (namespaces it reads, namespaces it writes, object prefixes outside the warehouse that it reads)
JOB_TABLES: dict[str, tuple[set[str], set[str], set[str]]] = {
    "bronze_clinical_lab": ({"raw_records"}, {"bronze"}, set()),
    "bronze_decode": (set(), {"bronze"}, {"landing", "manifests"}),
    "table_checks": ({"raw_records"}, set(), set()),
    "record_load": (set(), {"raw_records"}, {"records_input"}),
    "patient_split": ({"bronze"}, {"silver"}, set()),
    "signal_profile": ({"silver", "bronze", "raw_records"}, {"silver"}, set()),
    "silver_cases": ({"bronze", "silver"}, {"silver"}, set()),
    "silver_hypotension": ({"silver", "bronze"}, {"silver"}, set()),
    "silver_labels": ({"silver"}, {"silver"}, set()),
    "silver_reconcile": ({"bronze", "silver"}, set(), set()),
    "silver_signals": ({"bronze"}, {"silver"}, set()),
    "gold_dimensions": ({"silver", "bronze"}, {"gold"}, set()),
    "stream_features": (set(), {"feature", "stream"}, set()),
    "catalog_proof": ({"catalog_proof"}, {"catalog_proof"}, set()),
    "table_maintenance": ({"*"}, set(COMPACTED_NAMESPACES), set()),
}
WIDE = "*"


# The grants that the owner decided beyond what a job of the workload needs: the records identity also writes the record load's read copies, with no delete.
DECIDED: dict[str, dict[str, set[str]]] = {"records": {"records_input": {"write"}}}


def needed(workload: str, jobs: dict[str, str], tables: dict[str, tuple[set[str], set[str], set[str]]]) -> dict[str, set[str]]:
    """The modes that the jobs of ``workload`` need on each prefix, from the table. A layer writer needs read, write and delete in its own folders. The record
    load replaces the loaded tables and deletes nothing there. The maintenance workload reads the whole warehouse for its tag checks and only writes the
    folders it compacts, with no delete."""
    found: dict[str, set[str]] = {}
    for job, owner in jobs.items():
        if owner != workload:
            continue
        reads, writes, objects = tables[job]
        for prefix in objects:
            found.setdefault(prefix, set()).add("read")
        for namespace in reads:
            found.setdefault("warehouse" if namespace == WIDE else f"warehouse/{namespace}", set()).add("read")
        for namespace in writes:
            modes = {"write"} if workload == "maintenance" else {"read", "write"} if namespace == "raw_records" else {"read", "write", "delete"}
            found.setdefault(f"warehouse/{namespace}", set()).update(modes)
    if workload in jobs.values():
        for prefix, extra in DECIDED.get(workload, {}).items():
            found.setdefault(prefix, set()).update(extra)
    if workload == "maintenance" and "warehouse" in found:
        found = {prefix: modes - {"read"} if prefix != "warehouse" else modes for prefix, modes in found.items() if prefix == "warehouse" or modes - {"read"}}
    return found


def problems(jobs: dict[str, str], granted: dict[str, dict[str, set[str]]]) -> list[str]:
    """Each way that a job's workload reaches less than the job needs or more than any of its jobs need, as ``workload: what``."""
    found = []
    for workload in sorted(set(jobs.values())):
        have = granted.get(workload)
        if have is None:
            found.append(f"{workload}: the variable file holds no such workload")
            continue
        want = needed(workload, jobs, JOB_TABLES)
        for prefix, modes in sorted(want.items()):
            if not modes <= have.get(prefix, set()):
                found.append(f"{workload}: lacks {sorted(modes - have.get(prefix, set()))} on {prefix}")
        for prefix, modes in sorted(have.items()):
            if not modes <= want.get(prefix, set()):
                found.append(f"{workload}: has {sorted(modes - want.get(prefix, set()))} on {prefix}, which no job of it needs")
    return found


def granted_modes(document: dict[str, Any]) -> dict[str, dict[str, set[str]]]:
    return {name: {prefix: set(modes) for prefix, modes in entry["access"].items()} for name, entry in document["workloads"].items()}


def grants_document() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(GRANTS.read_text())
    return document


class JobTableTest(unittest.TestCase):
    def test_every_job_module_has_one_workload_and_one_row_of_the_table_and_no_other_does(self) -> None:
        modules = sorted(path.stem for path in (ROOT / "spark" / "jobs").glob("*.py") if path.stem != "__init__")
        self.assertEqual(modules, sorted(JOB_WORKLOADS))
        self.assertEqual(modules, sorted(JOB_TABLES))

    def test_every_workload_of_a_job_has_a_grant_a_group_and_a_service_and_only_the_streaming_job_s_runs_always(self) -> None:
        workloads = set(JOB_WORKLOADS.values())
        self.assertLessEqual(workloads, set(grants_document()["workloads"]))
        self.assertLessEqual(workloads, set(PROJECT_WORKLOAD_GIDS))
        self.assertEqual(set(SERVICE_WORKLOADS), workloads - {"stream"})
        limits = load_limits().services
        for workload in SERVICE_WORKLOADS:
            with self.subTest(workload=workload):
                self.assertTrue((ROOT / "compose" / "services" / f"spark_{workload}.yml").is_file())
                self.assertEqual(f"batch_{workload}", limits[f"spark_{workload}"].group)
        self.assertTrue((ROOT / "compose" / "services" / "spark_stream.yml").is_file())
        self.assertEqual("supporting", limits["spark_stream"].group)

    def test_a_job_resolves_to_its_workloads_service_and_profile_and_the_streaming_job_to_no_one_off(self) -> None:
        self.assertEqual(("spark_bronze", "batch_bronze"), (service_of("table_checks"), profile_of_job("table_checks")))
        self.assertEqual(("spark_records", "batch_records"), (service_of("record_load"), profile_of_job("record_load")))
        self.assertEqual(("spark_silver", "batch_silver"), (service_of("silver_reconcile"), profile_of_job("silver_reconcile")))
        self.assertEqual(("spark_gold", "batch_gold"), (service_of("gold_dimensions"), profile_of_job("gold_dimensions")))
        self.assertEqual("spark_maintenance", service_of("catalog_proof"))
        with self.assertRaisesRegex(JobWorkloadError, "stream_features runs as the always-on service spark_stream, so no launcher starts a second copy"):
            service_of("stream_features")
        with self.assertRaisesRegex(JobWorkloadError, "no workload"):
            workload_of("another_job")

    def test_the_job_that_writes_the_loaded_tables_and_the_job_that_checks_them_run_as_two_identities(self) -> None:
        self.assertEqual(("records", "bronze"), (workload_of("record_load"), workload_of("table_checks")))

    def test_the_records_credentials_are_placed_for_a_group_of_their_own_that_the_records_service_joins(self) -> None:
        placed = workload_variables({"values": {}}, "us-west-2")["workload_access_workloads"]
        self.assertEqual({"name": "records", "gid": 20111}, next(one for one in placed if one["name"] == "records"))
        self.assertEqual(len(placed), len({one["gid"] for one in placed}))
        service: Any = load_yaml((ROOT / "compose" / "services" / "spark_records.yml").read_text())
        job = service["services"]["spark_records"]
        self.assertEqual((["20111"], "records"), (job["group_add"], job["environment"]["SPARK_WORKLOAD"]))
        self.assertIn("workload_access_records:/run/workload_access:ro", job["volumes"])
        device = service["volumes"]["workload_access_records"]["driver_opts"]["device"]
        self.assertEqual("${RECORDS_ACCESS_DIR:-/run/workload_access/records}", device)

    def test_the_deploy_pulls_the_image_with_the_profile_of_every_spark_service(self) -> None:
        text = (ROOT / "ansible" / "roles" / "compose_stack" / "tasks" / "pull_images.yml").read_text()
        self.assertTrue({"batch_records", *SPARK_GROUPS})
        self.assertEqual(2, len(re.findall(r"--profile(?: '|', ')\*'", text)), "the listing and the pull each turn every profile on with '*'")
        self.assertEqual([], re.findall(r"--profile(?: |', ')(?!'?\*')", text), "no profile is named one by one")

    def test_no_launcher_in_the_repository_names_a_spark_service_by_hand_or_overrides_the_entry_point(self) -> None:
        """A launcher that starts a job takes its service, its profile and its command from ``job_workloads``, so no job starts under a layer's identity by
        chance, and it goes through the service's own entry point, the launcher that refuses a job of another workload."""
        launchers = []
        for folder in ("scripts", "orchestration"):
            for path in sorted((ROOT / folder).rglob("*.py")):
                text = path.read_text()
                if path.name == "job_workloads.py":
                    continue
                self.assertNotRegex(text, r'"spark_(records|bronze|silver|gold|maintenance)"', path.name)
                self.assertNotRegex(text, r'"python",\s*"spark[a-z_]*"', path.name)
                self.assertNotIn("--entrypoint", text, path.name)
                self.assertNotRegex(text, r"spark\.jobs\.[a-z_]+[\"'`]", path.name)
                if "job_command(" in text:
                    launchers.append(path.relative_to(ROOT).as_posix())
        self.assertEqual(["scripts/ingestion/record_job.py", "scripts/ingestion/table_checks.py", "scripts/stack/spark_run.py"], launchers)


class GrantTest(unittest.TestCase):
    def test_each_workload_reaches_what_its_jobs_read_and_write_and_nothing_else(self) -> None:
        self.assertEqual([], problems(JOB_WORKLOADS, granted_modes(grants_document())))

    def planted_job(self, job: str, workload: str) -> list[str]:
        return problems({**JOB_WORKLOADS, job: workload}, granted_modes(grants_document()))

    def test_a_job_moved_to_the_wrong_workload_is_named(self) -> None:
        cases = {
            "the Bronze decoder under Silver": ("bronze_decode", "silver", "silver: lacks ['read'] on landing"),
            "the Silver cases job under Bronze": ("silver_cases", "bronze", "bronze: lacks ['delete', 'read', 'write'] on warehouse/silver"),
            "the Gold dimensions under Silver": ("gold_dimensions", "silver", "silver: lacks ['delete', 'read', 'write'] on warehouse/gold"),
            "the table checks under Gold": ("table_checks", "gold", "gold: lacks ['read'] on warehouse/raw_records"),
            "the record load under Silver": ("record_load", "silver", "silver: lacks ['read'] on records_input"),
            "the record load under Bronze": ("record_load", "bronze", "bronze: lacks ['read'] on records_input"),
            "the maintenance under Bronze": ("table_maintenance", "bronze", "bronze: lacks ['read'] on warehouse"),
            "the catalog proof under Bronze": ("catalog_proof", "bronze", "bronze: lacks ['delete', 'read', 'write'] on warehouse/catalog_proof"),
            "the streaming job under Gold": ("stream_features", "gold", "gold: lacks ['delete', 'read', 'write'] on warehouse/feature"),
        }
        for label, (job, workload, named) in cases.items():
            with self.subTest(label):
                found = self.planted_job(job, workload)
                self.assertTrue([line for line in found if line.startswith(named)], found)

    def test_a_widened_grant_is_named(self) -> None:
        for label, workload, prefix, modes, named in (
            ("silver writes bronze", "silver", "warehouse/bronze", ["read", "write"], "silver: has ['write'] on warehouse/bronze"),
            ("gold reads landing", "gold", "landing", ["read"], "gold: has ['read'] on landing"),
            ("maintenance deletes in a layer", "maintenance", "warehouse/silver", ["write", "delete"], "maintenance: has ['delete'] on warehouse/silver"),
            ("maintenance writes the whole warehouse", "maintenance", "warehouse", ["read", "write"], "maintenance: has ['write'] on warehouse"),
            (
                "records deletes raw_records",
                "records",
                "warehouse/raw_records",
                ["read", "write", "delete"],
                "records: has ['delete'] on warehouse/raw_records",
            ),
            (
                "bronze, which checks the loaded tables, writes them",
                "bronze",
                "warehouse/raw_records",
                ["read", "write"],
                "bronze: has ['write'] on warehouse/raw_records",
            ),
            ("maintenance writes raw_records", "maintenance", "warehouse/raw_records", ["write"], "maintenance: has ['write'] on warehouse/raw_records"),
        ):
            with self.subTest(label):
                planted = copy.deepcopy(grants_document())
                planted["workloads"][workload]["access"][prefix] = modes
                self.assertTrue([line for line in problems(JOB_WORKLOADS, granted_modes(planted)) if line.startswith(named)])


if __name__ == "__main__":
    unittest.main()

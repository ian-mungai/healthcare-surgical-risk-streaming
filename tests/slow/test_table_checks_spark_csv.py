"""The table checks with a real Spark in a local process: a staged file that Spark would report as malformed puts no value on standard output or error.

Spark and its JVM write their reports straight to the process's standard error, so only a real Spark shows what they hold. It runs on this computer's Spark
(``/opt/homebrew/opt/apache-spark``) and Java, in a child process with a loopback session and synthetic rows, and is skipped where either is missing. The
staged cases are those of ``tests/fast/test_table_checks_sealed.py``.

Failure modes covered here, with a passing control:

- Spark's report of a malformed row, written by the JVM, holds a value of a sealed table's row.
- A supported file is refused, so the checks never reach Spark.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.process import run_command
from scripts.project_config import ROOT
from tests.fast.test_table_checks_sealed import MARKER, UNSUPPORTED

SPARK = Path("/opt/homebrew/opt/apache-spark/libexec")
JAVA = Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home")
CASES = ("rows of mixed endings", "a row with a field too many")
CHILD = r"""
import hashlib, importlib, json, sys
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession

from spark import table_checks as rules

job = importlib.import_module("spark.jobs.table_checks")
work, name = Path(sys.argv[1]), sys.argv[2]
data = (work / name).read_bytes()
session = (
    SparkSession.builder.appName("sealed").master("local[1]").config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.ui.enabled", "false").config("spark.eventLog.enabled", "false").config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
    .config("spark.local.dir", str(work / "local")).getOrCreate()
)
session.sparkContext.setLogLevel("WARN")
entry = rules.PlanTable("clinical_data", 117, name, hashlib.sha256(data).hexdigest(), len(data))
plan = rules.Plan("review", "load_review", "a" * 64, "empty_string", (entry,))
table = session.sql("SELECT * FROM VALUES ('1', 'one'), ('2', 'two') AS t(caseid, note)")
try:
    with patch.object(job, "snapshot_of", return_value=117), patch.object(session, "table", return_value=table):
        result = job.check_table(session, work, plan, entry, [])
    found = [[check.name, check.passed, check.detail] for check in result.checks]
except Exception as error:
    found = [["raised", False, type(error).__name__]]
finally:
    session.stop()
print("CHECKS " + json.dumps(found), flush=True)
"""


@unittest.skipUnless((SPARK / "python" / "lib" / "pyspark.zip").is_file() and JAVA.is_dir(), "this computer has no local Spark and Java 21")
class RealSparkSealedTest(unittest.TestCase):
    def run_case(self, data: bytes) -> tuple[list[list[object]], str]:
        with tempfile.TemporaryDirectory() as scratch:
            work = Path(scratch)
            (work / "clinical_data.csv").write_bytes(data)
            (work / "child.py").write_text(CHILD)
            libraries = sorted((SPARK / "python" / "lib").glob("py4j-*-src.zip"))
            environment = {
                "PATH": f"{JAVA / 'bin'}:/usr/bin:/bin",
                "HOME": os.environ.get("HOME", str(work)),
                "TMPDIR": str(work),
                "JAVA_HOME": str(JAVA),
                "SPARK_HOME": str(SPARK),
                "SPARK_LOCAL_IP": "127.0.0.1",
                "PYTHONPATH": ":".join([str(ROOT), str(SPARK / "python" / "lib" / "pyspark.zip"), *map(str, libraries)]),
                "PYTHONDONTWRITEBYTECODE": "1",
            }
            done = run_command(sys.executable, [str(work / "child.py"), str(work), "clinical_data.csv"], cwd=work, env=environment, timeout=180)
            shutil.rmtree(work / "local", ignore_errors=True)
        line = next((line for line in done.stdout.splitlines() if line.startswith("CHECKS ")), None)
        if line is None:
            self.fail(f"the child gave no result: {done.stderr[-2000:]}")
        found: list[list[object]] = json.loads(line.removeprefix("CHECKS "))
        return found, done.stdout + done.stderr

    def test_a_staged_file_that_spark_would_report_as_malformed_puts_no_value_on_standard_output_or_error(self) -> None:
        for name in CASES:
            with self.subTest(name):
                found, written = self.run_case(UNSUPPORTED[name])
                self.assertNotIn(MARKER, written)
                self.assertEqual([["staged file", False, "csv_unsupported"]], found)

    def test_control_a_supported_file_reaches_spark_and_its_rows_are_read(self) -> None:
        found, _ = self.run_case(b"caseid,note\r\n1,one\r\n2,two\r\n")
        self.assertEqual("staged file", found[0][0])
        self.assertTrue(found[0][1])
        self.assertIn("row count", [item[0] for item in found])


if __name__ == "__main__":
    unittest.main()

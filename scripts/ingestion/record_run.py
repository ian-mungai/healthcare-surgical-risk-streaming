"""Run a record load from the settings of the code location container.

A missing or blank setting stops the load before any call and is named. No message holds a value of a setting.

Settings that the host settings file already carries: ``WAREHOUSE_LOCATION`` (``s3://<bucket>/<path>``: the project's bucket and the warehouse path, which
the Spark job's service gets too) and ``AWS_REGION``. ``NESSIE_URI`` is Nessie as this container reaches it. Others, all with defaults:
``RECORD_AWS_PROFILE`` (``default``, the profile whose ``credential_process`` gives this workload its short-lived access, which makes the copies),
``RECORD_LOAD_DIR`` (``/opt/dagster/runs/record_loads``) and ``RECORD_JOB_DEADLINE_SECONDS`` (2400, how long the Spark job has before its container is
stopped; the job's own deadline, ``JOB_DEADLINE_SECONDS`` of its service, ends it earlier). The job itself runs as the records workload
(``scripts/ingestion/record_job.py``), so this container needs no key of its own for it.

``.venv/bin/python -m scripts.ingestion.record_run load --run-id RUN --reference reference.json`` runs the load by hand and prints its record.
``... record_run retire-airbyte --run-id RUN`` retires an unfinished run of the Airbyte release (``retire_airbyte_load``) and prints ``retired``.
"""

from __future__ import annotations

import math
import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from scripts.aws_cli import Aws, AwsError
from scripts.held_output import show_error
from scripts.ingestion.closed import APPROVED_STORAGE_ENDPOINT, QuietParser, is_approved_storage_endpoint
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.notice import ClosedError, FixedTextError
from scripts.ingestion.record_catalog import NessieCatalog
from scripts.ingestion.record_copy import CopyError, S3CopyStore
from scripts.ingestion.record_definitions import DefinitionError, check_warehouse
from scripts.ingestion.record_job import ComposeRecordJob
from scripts.ingestion.record_load import LoadError, LoadResult, RecordJob, load_records, retire_airbyte_load
from scripts.ingestion.store import S3Store
from scripts.operator_output import operator_command
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, read_own_file
from scripts.stack.groups import settings_from_environment as stack_settings
from scripts.stack.nessie import NessieClient, NessieError

DEFAULT_PROFILE = "default"
DEFAULT_RECORD_DIR = "/opt/dagster/runs/record_loads"
DEFAULT_JOB_DEADLINE_SECONDS = 2400.0
WAREHOUSE_LOCATION = re.compile(r"s3://([a-z0-9][a-z0-9-]{1,61}[a-z0-9])/([A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*)/?")
REGION_NAME = re.compile(r"[a-z]{2}(?:-[a-z]+)+-[0-9]")


class SettingsError(FixedTextError, RuntimeError):
    """A setting is missing, blank or not valid. The message names the setting and never its value."""


@dataclass(frozen=True, slots=True)
class RecordSettings:
    bucket: str
    region: str
    warehouse_path: str
    nessie_uri: str
    aws_profile: str
    record_dir: Path
    job_deadline_seconds: float
    endpoint: str


def setting(environment: Mapping[str, str], name: str, default: str | None = None) -> str:
    value = environment.get(name, default if default is not None else "").strip()
    if not value:
        raise SettingsError(f"the setting {name} is missing or blank")
    return value


def seconds(environment: Mapping[str, str], name: str, default: float) -> float:
    text = environment.get(name, "").strip()
    try:
        value = float(text) if text else default
    except ValueError:
        value = math.nan
    if not math.isfinite(value) or value <= 0:
        raise SettingsError(f"the setting {name} must be a positive number of seconds")
    return value


def plain_http(name: str, value: str) -> str:
    try:
        parts = urlsplit(value)
    except ValueError:
        raise SettingsError(f"the setting {name} must be a plain http URL with a host") from None
    if parts.scheme != "http" or not parts.hostname:
        raise SettingsError(f"the setting {name} must be a plain http URL with a host")
    return value


def warehouse(environment: Mapping[str, str]) -> tuple[str, str]:
    """The project's bucket and the warehouse path in it, from ``WAREHOUSE_LOCATION`` (``s3://<bucket>/<path>``), which the host settings already carry."""
    found = WAREHOUSE_LOCATION.fullmatch(setting(environment, "WAREHOUSE_LOCATION"))
    if found is None:
        raise SettingsError("the setting WAREHOUSE_LOCATION must be s3://<bucket>/<path>")
    return found.group(1), found.group(2)


def storage_endpoint(environment: Mapping[str, str]) -> str:
    """The address of the AIStor service that the AWS command line is given: exactly the approved one. A container with none or another is refused."""
    value = environment.get("AWS_ENDPOINT_URL_S3", "")
    if not is_approved_storage_endpoint(value):
        raise SettingsError(f"the setting AWS_ENDPOINT_URL_S3 must be exactly the address of the AIStor service, {APPROVED_STORAGE_ENDPOINT}")
    return value


def project_store(environment: Mapping[str, str]) -> S3Store:
    """The project's bucket as the code location reaches it, for a job that only reads the bucket: the bucket is the one of ``WAREHOUSE_LOCATION``, the
    region is ``AWS_REGION`` and the profile is ``RECORD_AWS_PROFILE`` (``default``, the workload's own). None of the three is a setting of the owner's
    ``.env``, which the container does not have."""
    bucket, _ = warehouse(environment)
    return S3Store(
        Aws(setting(environment, "RECORD_AWS_PROFILE", DEFAULT_PROFILE), setting(environment, "AWS_REGION"), endpoint=storage_endpoint(environment)), bucket
    )


def settings_from_environment(environment: Mapping[str, str]) -> RecordSettings:
    """The settings of a load from the container's environment. Raise ``SettingsError`` for the first setting that is missing, blank or not valid."""
    nessie_uri = plain_http("NESSIE_URI", setting(environment, "NESSIE_URI"))
    bucket, path = warehouse(environment)
    region = setting(environment, "AWS_REGION")
    try:
        check_warehouse(bucket, path)
    except DefinitionError:
        raise SettingsError("the setting WAREHOUSE_LOCATION is not valid for the project's bucket") from None
    if REGION_NAME.fullmatch(region) is None:
        raise SettingsError("the setting AWS_REGION is not an AWS region name")
    return RecordSettings(
        bucket,
        region,
        path,
        nessie_uri,
        setting(environment, "RECORD_AWS_PROFILE", DEFAULT_PROFILE),
        Path(setting(environment, "RECORD_LOAD_DIR", DEFAULT_RECORD_DIR)),
        seconds(environment, "RECORD_JOB_DEADLINE_SECONDS", DEFAULT_JOB_DEADLINE_SECONDS),
        storage_endpoint(environment),
    )


def compose_job(deadline_seconds: float) -> RecordJob:
    """The record job as the code location starts it, with the stack's own settings."""
    return ComposeRecordJob(stack_settings(), deadline_seconds)


def run_load(settings: RecordSettings, run_id: str, reference: ManifestRef) -> LoadResult:
    """Build the store, the catalog and the job from the settings and run the load for the run."""
    return load_records(
        store=S3CopyStore(Aws(settings.aws_profile, settings.region, endpoint=settings.endpoint), settings.bucket),
        reference=reference,
        run_id=run_id,
        catalog=NessieCatalog(NessieClient(settings.nessie_uri)),
        job=compose_job(settings.job_deadline_seconds),
        record_dir=settings.record_dir,
    )


@operator_command
def main(argv: list[str] | None = None, environment: Mapping[str, str] | None = None) -> int:
    parser = QuietParser(prog="scripts.ingestion.record_run", description="Run a record load by hand.")
    commands = parser.add_subparsers(dest="command", required=True)
    loader = commands.add_parser("load")
    loader.add_argument("--run-id", required=True)
    loader.add_argument("--reference", type=Path, required=True, help="the manifest reference file of the passed check")
    retirement = commands.add_parser("retire-airbyte")
    retirement.add_argument("--run-id", required=True, help="an unfinished run of the Airbyte release")
    arguments = parser.parse_args(argv)
    try:
        # A load reads its reference before any setting, so a file that it refuses is refused whatever the settings hold.
        reference = None
        if arguments.command == "load":
            reference = ManifestRef.from_json(read_own_file(arguments.reference, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True).decode("utf-8"))
        settings = settings_from_environment(os.environ if environment is None else environment)
        if reference is None:
            retire_airbyte_load(
                store=S3CopyStore(Aws(settings.aws_profile, settings.region, endpoint=settings.endpoint), settings.bucket),
                catalog=NessieCatalog(NessieClient(settings.nessie_uri)),
                record_dir=settings.record_dir,
                run_id=arguments.run_id,
            )
            sys.stdout.write("retired\n")
            return 0
        result = run_load(settings, arguments.run_id, reference)
    except (SettingsError, LoadError, CopyError, NessieError, DefinitionError, ClosedError, AwsError) as error:
        return show_error(error)
    except (OSError, ValueError) as error:
        return show_error(error)
    sys.stdout.write(result.to_json())
    return 0


if __name__ == "__main__":
    sys.exit(main())

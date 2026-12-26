"""Every Compose service file holds the properties that the design requires, and the limits file and the Compose files name the same services.

The first group reads the real files, so a later service is held to the same rules. The second group plants one defect at a time in a copy of
the PostgreSQL service and expects the checker to name that defect, so a check that stopped looking would fail here.
"""

from __future__ import annotations

import copy
import posixpath
import re
import tempfile
import traceback
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.images import pins
from scripts.infra.host import PROJECT_WORKLOAD_GIDS
from scripts.stack import groups
from scripts.stack.limits import variable_name
from tests.fast.git_fixture import ROOT, ScanRefusal, listed_files
from tests.fast.scan_forms import yaml_document
from tests.fast.test_vm_target_switches import scratch_ansible, snapshot, track
from tests.fast.tool_answers import (
    DEFAULT_HOST,
    HOST_RENDERED_NAMES,
    HOST_SETTINGS,
    compose_model,
    compose_resolved,
    file_model,
    host_variables,
    short_volume,
    staged_limits,
    synthetic_image,
)

IMAGE = re.compile(r"^[a-z0-9./_-]+:(?!latest@)[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$")
PROJECT_IMAGE = re.compile(r"^\$\{(IMAGE_[A-Z0-9_]+):\?render the image pins first\}$")
PROJECT_SERVICE_IMAGES = {
    "dagster_code_location": "IMAGE_DAGSTER",
    "dagster_daemon": "IMAGE_DAGSTER",
    "dagster_webserver": "IMAGE_DAGSTER",
    "replay": "IMAGE_REPLAY",
    "spark_records": "IMAGE_SPARK",
    "spark_bronze": "IMAGE_SPARK",
    "spark_silver": "IMAGE_SPARK",
    "spark_gold": "IMAGE_SPARK",
    "spark_maintenance": "IMAGE_SPARK",
    "spark_stream": "IMAGE_SPARK",
}
RESTART_POLICIES = {"always", "unless-stopped"}
HEALTHCHECK_FIELDS = {"test", "interval", "timeout", "retries", "start_period"}
HOST_NETWORK_SERVICES = {"caddy"}
# The host paths that a collector may read, by the source on the host and always read-only: the runtime sockets of Docker and containerd for container
# metrics and logs, and the kernel's process and system folders. No other service has one, and the target in the container is free.
READ_ONLY_HOST_SOURCES = {"alloy": {"/var/run/docker.sock", "/run/containerd/containerd.sock", "/proc", "/sys"}}
DOCKER_SOCKET = "/var/run/docker.sock:/var/run/docker.sock"
# The folders that each published image declares as volumes (its ``VOLUME`` instructions), as ``docker image inspect --format '{{json .Config.Volumes}}'``
# answers for the digest. Docker makes a volume without a name for each one that no mount of the service covers, and the start guard refuses such a volume.
IMAGE_VOLUMES: dict[str, tuple[str, ...]] = {
    "apache/kafka:4.4.0@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b": (
        "/etc/kafka/secrets",
        "/mnt/shared/config",
        "/var/lib/kafka/data",
    ),
    "apicurio/apicurio-registry:3.3.5@sha256:1b58c48774500fa41ed676a72bc5e60b5fc7de9c0473488732c5b83d579b45d1": (),
    "caddy:2.11.9@sha256:fc9cbc100585871d18d4e451cca7021785c90a7006087427ae5ceb3e4efe6424": (),
    "ghcr.io/projectnessie/nessie:0.110.1@sha256:47c198849a6fa2be9273ddb9e25f9131a5486301b63c72859961369022e25db9": (),
    "grafana/alloy:v1.22.0@sha256:f520f92be9ec37af83df426692d578411f039b0663e0456812c8f39015af8f8f": (),
    "grafana/grafana:13.3.1@sha256:1c88285f1dd391a62232c010e6c224846e6a73bdc583b3365be2eba614b7919e": (),
    "grafana/loki:3.7.10@sha256:6d789ab9a603ee4429d0fdc4d11512bf2423e8a8c5fc898a9e5aa2d8471ce459": (),
    "openbao/openbao:2.7.3@sha256:ba4b133eb9586630024e71a617e66f37f29cc3534cdd46a6233e098ceded8dc9": (),
    "postgres:18.7@sha256:ec003ee60c23d320d1b81868f255a6fc724ac06d8f1ced4468532f7d8593f357": ("/var/lib/postgresql",),
    "prom/prometheus:v3.16.0@sha256:89c1a644817e9ad70fa2af76c84898e327c1de7063735f962e8313b1e28672c3": ("/prometheus",),
    "quay.io/minio/aistor/minio:RELEASE.2026-09-19T17-05-25Z@sha256:a94e1fe399bd050fe6d6148839597a4995350c0e62c9e83f0cec8b5630ed0a1e": ("/data",),
    "trinodb/trino:484@sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f": (),
}
# The exact host paths that the design names for a service: the Tailscale socket folder for the gateway and, by the owner's decision, the Docker socket for the
# code location that runs the jobs.
HOST_PATH_VOLUMES = {"caddy": {"/var/run/tailscale:/var/run/tailscale:ro"}, "dagster_code_location": {DOCKER_SOCKET}}


def gated_services() -> frozenset[str]:
    """Trino, the replay, the orchestration services and the streaming job use the lake. The connection step starts them only on a check of the bucket in
    the same run, so Docker must not start them on its own when its daemon starts or a container exits: the three lists as Ansible gives them to the
    default host of the snapshot (``host_variables``)."""
    variables = host_variables(snapshot(), *DEFAULT_HOST)
    lists = ("compose_stack_lake_services", "compose_stack_orchestration_services", "compose_stack_stream_services")
    return frozenset(service for name in lists for service in variables[name])


def compose() -> Path:
    """The compose folder of the staged snapshot (``snapshot``): every file that these checks read is what the index holds, never the work tree."""
    return snapshot() / "compose"


def services_folder() -> Path:
    return compose() / "services"


def root_file() -> dict[str, Any]:
    """The root Compose file as it is written, read by the strict reader: the list of files that it includes is a rule of the repository's layout."""
    document = yaml_document("compose/compose.yml", (compose() / "compose.yml").read_bytes())
    if not isinstance(document, dict):
        raise ScanRefusal("compose/compose.yml: not a mapping, which the reader does not read")
    return document


def written_model() -> dict[str, Any]:
    """Compose's model of the snapshot with each field as the files write it (``compose_model``, not interpolated)."""
    return compose_model(snapshot(), interpolate=False)


def service_document(name: str) -> dict[str, Any]:
    """One service of Compose's own model of the snapshot (every ``include`` and ``extends`` resolved by Compose), in the form that the property checks
    read: the service's fields as written, each volume entry as ``source:target`` (``:ro`` when read-only) and each secret that keeps its default target
    as its name; and the project's declared volumes, secrets and configs as Compose resolves them (their paths interpolated and resolved by Compose)."""
    model = written_model()
    if name not in model["services"]:
        raise ScanRefusal(f"compose/services/{name}.yml: a service that Compose does not load, which the checks do not read")
    service = copy.deepcopy(model["services"][name])
    if "volumes" in service:
        service["volumes"] = [short_volume(entry) for entry in service["volumes"]]
    if "secrets" in service:
        service["secrets"] = [short_secret(entry) for entry in service["secrets"]]
    loaded = compose_model(snapshot())
    return {"services": {name: service}, **{key: copy.deepcopy(loaded.get(key) or {}) for key in ("volumes", "secrets", "configs")}}


def short_secret(entry: object) -> object:
    """A secret of the written model as its name when it keeps Compose's default target, as the short form writes it."""
    if isinstance(entry, dict) and set(entry) == {"source", "target"} and entry["target"] == f"/run/secrets/{entry['source']}":
        return entry["source"]
    return entry


def staged_images() -> list[dict[str, Any]]:
    """The project images of ``compose_stack_built_images`` as Ansible loads it from the snapshot (``host_variables``)."""
    return list(host_variables(snapshot(), *DEFAULT_HOST)["compose_stack_built_images"])


def project_variables() -> set[str]:
    """The ``IMAGE_<NAME>`` setting of each project image of the snapshot's catalog."""
    return {pins.variable_name(image["name"]) for image in staged_images()}


def host_mount_allowed(name: str, volume: object) -> bool:
    """Whether a volume entry is a host path that the design names for this service: an exact entry, or a source of the read-only list with the mode ro."""
    text = str(volume)
    parts = text.split(":")
    return text in HOST_PATH_VOLUMES.get(name, set()) or (len(parts) == 3 and parts[2] == "ro" and parts[0] in READ_ONLY_HOST_SOURCES.get(name, set()))


def effective_environment(name: str) -> dict[str, Any]:
    """The whole environment that Compose gives the service ``name`` in its full model of the snapshot (``compose_model``, resolved with the host's
    synthetic settings): its ``environment`` and every setting of its ``env_file`` files, each name and value as Compose interpolates it for the
    project. The credential check reads it beside the written environment, and the names of the files that the host renders (``HOST_RENDERED_NAMES``)
    are the host's settings, which the role's tests hold."""
    return dict((compose_model(snapshot())["services"].get(name) or {}).get("environment") or {})


def settings(environment: object) -> dict[str, Any]:
    """A service's ``environment`` as written, in either of Compose's forms: a mapping, or a list of ``NAME=value`` (a name alone has no value)."""
    if isinstance(environment, list):
        return {str(entry).partition("=")[0]: str(entry).partition("=")[2] or None for entry in environment}
    return dict(environment) if isinstance(environment, dict) else {}


def service_problems(name: str, document: dict[str, Any]) -> list[str]:
    """Each way that one service file departs from the design, as a fixed sentence that names the property and the service file: never a setting's
    name or value, which Compose can interpolate from a settings file."""
    problems: list[str] = []
    services = document.get("services")
    if not isinstance(services, dict) or list(services) != [name]:
        return [f"{name}: the file must define exactly one service, named like the file"]
    service = services[name]
    image = str(service.get("image", ""))
    profiles = service.get("profiles")
    batch = isinstance(profiles, list) and len(profiles) == 1 and re.fullmatch(r"batch_[a-z][a-z0-9_]*", str(profiles[0])) is not None
    project = PROJECT_IMAGE.match(image)
    if image.startswith("${"):
        if project is None or project.group(1) not in project_variables():
            problems.append(f"{name}: image must name a project image through the one setting of the pin file (IMAGE_<NAME>), and the list must name the image")
        elif PROJECT_SERVICE_IMAGES.get(name) != project.group(1):
            problems.append(
                f"{name}: image must read its own pin ({PROJECT_SERVICE_IMAGES.get(name, 'none: this service uses no project image')}), not {project.group(1)}"
            )
    elif not IMAGE.match(image):
        problems.append(f"{name}: image must be pinned by a tag other than latest and by a sha256 digest, or be a project image named through the pin file")
    if "build" in service:
        problems.append(f"{name}: no service builds an image on the host: the owner's computer builds and pushes the project images")
    if service.get("platform") != "linux/amd64":
        problems.append(f"{name}: platform must be linux/amd64")
    if not re.fullmatch(rf"\$\{{{variable_name(name)}:\?[^}}]+\}}", str(service.get("mem_limit", ""))):
        problems.append(f"{name}: mem_limit must read {variable_name(name)} from the rendered limits and fail when it is unset")
    health = service.get("healthcheck")
    if not batch and (not isinstance(health, dict) or not set(health) >= HEALTHCHECK_FIELDS):
        problems.append(f"{name}: healthcheck must set {', '.join(sorted(HEALTHCHECK_FIELDS))}")
    if batch and service.get("restart") != "no":
        problems.append(f"{name}: a batch job's restart must be no")
    gated = name in gated_services()
    if gated and service.get("restart") != "no":
        problems.append(f"{name}: a service that uses the lake starts only from the gated start, so its restart must be no")
    if not batch and not gated and service.get("restart") not in RESTART_POLICIES:
        problems.append(f"{name}: restart must be one of {', '.join(sorted(RESTART_POLICIES))}")
    volumes = service.get("volumes") or []
    declared = document.get("volumes") or {}
    named = [str(volume).split(":")[0] for volume in volumes if not host_mount_allowed(name, volume)]
    if not volumes or any(not re.fullmatch(r"[a-z][a-z0-9_]*", source) or source not in declared for source in named):
        problems.append(f"{name}: data must live in declared named volumes, with no host path")
    if service.get("network_mode") == "host" and (name not in HOST_NETWORK_SERVICES or service.get("ports")):
        problems.append(f"{name}: network_mode host would listen on every address")
    for port in service.get("ports") or []:
        if not isinstance(port, str) or not re.match(r"127\.0\.0\.1:", port):
            problems.append(f"{name}: every published port must bind 127.0.0.1")
    written = settings(service.get("environment"))
    effective = effective_environment(name)
    place = f"{name} (compose/services/{name}.yml)"
    if any(
        re.search(r"PASSWORD|SECRET|TOKEN|KEY|LICEN[CS]E", str(key))
        and not str(key).endswith("_FILE")
        and (written.get(key) or (key not in HOST_RENDERED_NAMES and effective.get(key)))
        for key in {*written, *effective}
    ):
        problems.append(f"{place}: a setting whose name marks a credential must come from a secrets file, not a value in the file")
    declared_secrets = document.get("secrets") or {}
    if any((secret if isinstance(secret, str) else secret.get("source")) not in declared_secrets for secret in service.get("secrets") or []):
        problems.append(f"{place}: a secret that the service mounts is not declared in the file")
    return problems


class ServiceFilesTest(unittest.TestCase):
    def test_the_checks_read_the_compose_files_of_the_staged_snapshot_and_never_the_work_tree(self) -> None:
        self.assertEqual(snapshot() / "compose", compose())
        self.assertFalse(compose().is_relative_to(Path(__file__).resolve().parents[2]))

    def test_the_root_file_names_the_project_and_includes_every_service_file_and_nothing_else(self) -> None:
        root = root_file()
        self.assertRegex(str(root.get("name")), r"^[a-z][a-z0-9_]*$")
        self.assertEqual(sorted(f"services/{path.name}" for path in services_folder().glob("*.yml")), sorted(root["include"]))
        self.assertEqual({"name", "include"}, set(root))

    def test_each_service_file_defines_its_namesake_service_and_no_other(self) -> None:
        """Compose's model of each service file alone: two files that swap their services hold the same set of services, so only this check fails."""
        files = sorted(services_folder().glob("*.yml"))
        self.assertTrue(files)
        defined = {path.stem: sorted(file_model(snapshot(), f"compose/services/{path.name}")["services"]) for path in files}
        self.assertEqual({path.stem: [path.stem] for path in files}, defined)

    def test_two_staged_service_files_that_swap_their_services_fail_the_namesake_check(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            for stem, other in (("loki", "postgres"), ("postgres", "loki")):
                path = ansible.parent / "compose" / "services" / f"{stem}.yml"
                text = path.read_text()
                self.assertTrue(text.startswith(f"services:\n  {stem}:\n"))
                track(path, text.replace(f"services:\n  {stem}:\n", f"services:\n  {other}:\n", 1))
            with self.assertRaises(AssertionError):
                self.test_each_service_file_defines_its_namesake_service_and_no_other()

    def test_every_service_file_holds_the_designed_properties(self) -> None:
        files = sorted(services_folder().glob("*.yml"))
        self.assertTrue(files)
        self.assertEqual(sorted(path.stem for path in files), sorted(written_model()["services"]), "each service file defines one service, named like the file")
        built = host_variables(snapshot(), *DEFAULT_HOST).get("compose_stack_built_images") or []
        catalog = {pins.variable_name(str(image.get("name"))) for image in built if isinstance(image, dict)}
        self.assertEqual([], sorted(set(PROJECT_SERVICE_IMAGES.values()) - catalog), "the image catalog has no image that a service reads")
        loaded = compose_model(snapshot())["services"]
        for service, variable in PROJECT_SERVICE_IMAGES.items():
            with self.subTest(image=service):
                self.assertTrue(loaded[service]["image"] == synthetic_image(variable.removeprefix("IMAGE_").lower()), "Compose gives another image")
        for path in files:
            with self.subTest(service=path.stem):
                self.assertEqual([], service_problems(path.stem, service_document(path.stem)))

    def test_the_compose_services_and_the_limits_file_name_the_same_services(self) -> None:
        limits = staged_limits(snapshot())
        written = set(written_model()["services"])
        in_limits = {name for name, entry in limits.services.items() if entry.runtime == "compose"}
        self.assertEqual([], sorted(written - in_limits), "a Compose service has no entry in the limits file")
        self.assertEqual([], sorted(in_limits - written), "a Compose entry in the limits file has no service")
        loaded = compose_model(snapshot())["services"]
        for name in sorted(in_limits):
            with self.subTest(service=name):
                self.assertTrue(int(loaded[name]["mem_limit"]) == limits.services[name].memory_limit_mib * 1024 * 1024, "Compose gives another limit")

    def test_a_staged_limits_file_without_a_service_fails_the_limits_test_when_the_work_tree_copy_is_restored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            limits = ansible.parent / "compose" / "limits.yml"
            original = limits.read_text()
            track(limits, original.replace("  postgres:\n    runtime: compose\n    group: supporting\n    memory_limit_mib: 1024\n", ""))
            limits.write_text(original)
            name = "test_the_compose_services_and_the_limits_file_name_the_same_services"
            with self.assertRaises(AssertionError) as failed:
                getattr(ServiceFilesTest(name), name)()
        self.assertIn("a Compose service has no entry in the limits file", str(failed.exception))

    def test_a_service_file_whose_key_repeats_or_whose_tag_does_not_load_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        for planted, line in (("    image: a\n    image: plantedsecretvalue\n", 4), ("    image: !!int plantedsecretvalue\n", 3)):
            with self.subTest(planted=planted), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                track(ansible.parent / "compose" / "services" / "postgres.yml", f"services:\n  postgres:\n{planted}")
                try:
                    service_document("postgres")
                except Exception as error:
                    printed = "".join(traceback.format_exception(error))
                    self.assertIsInstance(error, ScanRefusal, "a refusal of another kind")
                else:
                    self.fail("a service file that does not load was read")
                self.assertIn(f"compose/services/postgres.yml:{line}", printed)
                self.assertFalse("plantedsecretvalue" in printed, "the refusal shows the file's text")

    def test_a_staged_image_catalog_without_an_image_that_a_service_reads_fails_the_properties_test_when_the_work_tree_copy_is_restored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            variables = ansible / "group_vars" / "all.yml"
            original = variables.read_text()
            dagster = original[original.index("  - tag: surgical-risk-dagster") : original.index("  - tag: surgical-risk-spark")]
            track(variables, original.replace(dagster, ""))
            variables.write_text(original)
            name = "test_every_service_file_holds_the_designed_properties"
            with self.assertRaises(AssertionError) as failed:
                getattr(ServiceFilesTest(name), name)()
        self.assertIn("the image catalog has no image that a service reads", str(failed.exception))

    def test_a_staged_limits_file_with_a_tag_that_does_not_load_is_refused_by_its_place_and_never_by_its_value(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            limits = ansible.parent / "compose" / "limits.yml"
            original = limits.read_text()
            track(limits, original.replace("memory_limit_mib: 1024", "memory_limit_mib: !!int plantedsecretvalue", 1))
            limits.write_text(original)
            name = "test_the_compose_services_and_the_limits_file_name_the_same_services"
            try:
                getattr(ServiceFilesTest(name), name)()
            except Exception as error:
                text = "".join(traceback.format_exception(error))
                self.assertIsInstance(error, ScanRefusal, "a refusal of another kind")
            else:
                self.fail("a limits file that does not load was read")
        self.assertIn("compose/limits.yml:7", text)
        self.assertFalse("plantedsecretvalue" in text, "the refusal shows the staged value")

    def test_a_property_that_a_staged_extends_gives_a_service_is_held_to_the_design(self) -> None:
        """Loki extends a staged base service that builds its image: Compose gives Loki the build, which the design forbids."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            loki = ansible.parent / "compose" / "services" / "loki.yml"
            original = loki.read_text()
            track(loki.parent.parent / "planted_base.yml", "services:\n  base:\n    build: .\n")
            track(loki, original.replace("  loki:\n", "  loki:\n    extends:\n      file: ../planted_base.yml\n      service: base\n", 1))
            loki.write_text(original)
            name = "test_every_service_file_holds_the_designed_properties"
            with self.assertRaises(AssertionError):
                getattr(ServiceFilesTest(name), name)()

    def test_every_published_port_variable_has_a_default_so_a_service_starts_without_one(self) -> None:
        for path in services_folder().glob("*.yml"):
            for port in service_document(path.stem)["services"][path.stem].get("ports") or []:
                with self.subTest(service=path.stem, port=port):
                    self.assertRegex(port, r"^127\.0\.0\.1:(\d+|\$\{[A-Z_]+:-\d+\}):\d+$")


CREDENTIAL_REASON = "postgres (compose/services/postgres.yml): a setting whose name marks a credential must come from a secrets file, not a value in the file"


def uncovered_volumes(service: dict[str, Any]) -> list[str]:
    """The folders that the service's published image declares as volumes and that no volume or tmpfs mount of the service covers."""
    mounts = [str(entry).split(":")[1] for entry in service.get("volumes") or []] + [str(entry).split(":")[0] for entry in service.get("tmpfs") or []]
    return sorted(set(IMAGE_VOLUMES[str(service["image"])]) - {posixpath.normpath(mount) for mount in mounts})


class ImageVolumesTest(unittest.TestCase):
    def published(self) -> dict[str, dict[str, Any]]:
        services = {path.stem: service_document(path.stem)["services"][path.stem] for path in services_folder().glob("*.yml")}
        return {name: service for name, service in services.items() if not str(service["image"]).startswith("${")}

    def test_the_table_names_the_published_image_of_every_service_and_no_other(self) -> None:
        self.assertEqual(sorted(IMAGE_VOLUMES), sorted({str(service["image"]) for service in self.published().values()}))

    def test_every_folder_that_an_image_declares_as_a_volume_is_covered_by_a_mount_of_its_service(self) -> None:
        for name, service in sorted(self.published().items()):
            with self.subTest(service=name):
                self.assertEqual([], uncovered_volumes(service), "Docker makes a volume without a name for it, and the start guard refuses the start")

    def test_a_declared_folder_without_its_mount_is_named_and_a_mount_above_it_does_not_cover_it(self) -> None:
        service = self.published()["postgres"]
        self.assertEqual(["/var/lib/postgresql"], uncovered_volumes(service | {"volumes": []}))
        self.assertEqual(["/var/lib/postgresql"], uncovered_volumes(service | {"volumes": ["postgres_data:/var/lib"]}))
        self.assertEqual([], uncovered_volumes(service | {"volumes": [], "tmpfs": ["/var/lib/postgresql:ro"]}))

    def test_no_project_image_declares_a_volume(self) -> None:
        files = listed_files(ROOT, "--", "*Dockerfile*")
        self.assertTrue(files)
        self.assertEqual([], [name for name in files if re.search(r"(?mi)^\s*VOLUME\b", (snapshot() / name).read_text())])


class HostNetworkExceptionTest(unittest.TestCase):
    def caddy(self) -> dict[str, Any]:
        return copy.deepcopy(service_document("caddy"))

    def test_the_real_caddy_file_has_no_problem(self) -> None:
        self.assertEqual([], service_problems("caddy", self.caddy()))

    def test_caddy_with_a_published_port_is_named(self) -> None:
        document = self.caddy()
        document["services"]["caddy"]["ports"] = ["127.0.0.1:9440:9440"]
        self.assertIn("network_mode", service_problems("caddy", document)[0])

    def test_caddy_with_another_host_path_is_named(self) -> None:
        document = self.caddy()
        document["services"]["caddy"]["volumes"].append("/etc:/etc:ro")
        self.assertIn("named volumes", service_problems("caddy", document)[0])

    def test_another_service_on_the_host_network_or_with_the_socket_folder_is_named(self) -> None:
        document = copy.deepcopy(service_document("postgres"))
        document["services"]["postgres"]["network_mode"] = "host"
        self.assertIn("network_mode", service_problems("postgres", document)[0])
        document = copy.deepcopy(service_document("postgres"))
        document["services"]["postgres"]["volumes"].append("/var/run/tailscale:/var/run/tailscale:ro")
        self.assertIn("named volumes", service_problems("postgres", document)[0])


PUBLISHED_PORT = re.compile(r"127\.0\.0\.1:\$\{[A-Z_]+:-(\d+)\}:\d+")


def port_clashes(documents: dict[str, dict[str, Any]]) -> list[str]:
    """Each default host port that more than one service publishes, with the services that publish it."""
    publishers: dict[int, list[str]] = {}
    for name, document in documents.items():
        for entry in document["services"][name].get("ports") or []:
            if match := PUBLISHED_PORT.fullmatch(str(entry)):
                publishers.setdefault(int(match[1]), []).append(name)
    return [f"port {port}: {', '.join(names)}" for port, names in sorted(publishers.items()) if len(names) > 1]


class PublishedPortTest(unittest.TestCase):
    """Two services that publish the same default host port cannot both start on one host."""

    def documents(self) -> dict[str, dict[str, Any]]:
        return {path.stem: copy.deepcopy(service_document(path.stem)) for path in sorted(services_folder().glob("*.yml"))}

    def test_no_two_services_publish_the_same_default_host_port(self) -> None:
        documents = self.documents()
        self.assertGreaterEqual(sum(1 for document in documents.values() if (next(iter(document["services"].values())).get("ports"))), 6)
        self.assertEqual([], port_clashes(documents))

    def test_a_planted_second_service_on_a_published_port_is_named_with_both_services(self) -> None:
        documents = self.documents()
        documents["loki"]["services"]["loki"]["ports"] = ["127.0.0.1:${LOKI_HOST_PORT:-5432}:3100"]
        self.assertEqual(["port 5432: loki, postgres"], port_clashes(documents))


class CollectorMountTest(unittest.TestCase):
    """Alloy reads the container runtimes' sockets and the kernel's folders from the host, read-only, and nothing else of the host."""

    def alloy(self) -> dict[str, Any]:
        return copy.deepcopy(service_document("alloy"))

    def test_the_real_alloy_file_has_no_problem_and_mounts_both_sockets_read_only_as_volumes_not_as_secrets(self) -> None:
        document = self.alloy()
        service = document["services"]["alloy"]
        self.assertEqual([], service_problems("alloy", document))
        host_volumes = sorted(str(volume) for volume in service["volumes"] if str(volume).startswith("/"))
        self.assertEqual(["/run/containerd/containerd.sock:/run/containerd/containerd.sock:ro", "/var/run/docker.sock:/var/run/docker.sock:ro"], host_volumes)
        self.assertEqual({"postgres_alloy_password"}, set(service["secrets"]))
        self.assertEqual(
            {"postgres_alloy_password"}, set(file_model(snapshot(), "compose/services/alloy.yml").get("secrets") or {}), "the secrets alloy.yml declares"
        )

    def test_each_named_host_path_is_allowed_read_only_and_a_control_passes(self) -> None:
        for source in ("/var/run/docker.sock", "/run/containerd/containerd.sock", "/proc", "/sys"):
            with self.subTest(source=source):
                document = self.alloy()
                document["services"]["alloy"]["volumes"].append(f"{source}:/host{source}:ro")
                self.assertEqual([], service_problems("alloy", document))

    def test_an_extra_host_mount_or_one_that_is_not_read_only_is_named(self) -> None:
        for volume in (
            "/etc:/etc:ro",
            "/:/rootfs:ro",
            "/var/lib/docker:/var/lib/docker:ro",
            "/proc:/host/proc",
            "/sys:/host/sys:rw",
            "/proc:/host/proc:ro,z",
            "/proc",
        ):
            with self.subTest(volume=volume):
                document = self.alloy()
                document["services"]["alloy"]["volumes"].append(volume)
                self.assertIn("named volumes", service_problems("alloy", document)[0])

    def test_the_docker_socket_without_the_read_only_mode_is_named(self) -> None:
        document = self.alloy()
        volumes = document["services"]["alloy"]["volumes"]
        volumes[:] = [str(volume).removesuffix(":ro") for volume in volumes]
        self.assertIn("named volumes", service_problems("alloy", document)[0])

    def test_no_other_service_may_read_a_host_path_that_alloy_may(self) -> None:
        for name in ("postgres", "grafana", "loki"):
            with self.subTest(service=name):
                document = copy.deepcopy(service_document(name))
                document["services"][name]["volumes"].append("/proc:/host/proc:ro")
                self.assertIn("named volumes", service_problems(name, document)[0])


class DockerSocketExceptionTest(unittest.TestCase):
    """The owner's decision: the Docker socket is mounted into the Dagster container that runs the jobs, and into no other container."""

    def code_location(self) -> dict[str, Any]:
        return copy.deepcopy(service_document("dagster_code_location"))

    def test_the_real_code_location_file_mounts_the_socket_and_has_no_problem(self) -> None:
        document = self.code_location()
        self.assertIn(DOCKER_SOCKET, document["services"]["dagster_code_location"]["volumes"])
        self.assertEqual([], service_problems("dagster_code_location", document))

    def test_no_other_service_file_mounts_the_socket(self) -> None:
        """The collector is the one other holder, by the owner's decision, and reads it read-only."""
        expected = {"dagster_code_location": [DOCKER_SOCKET], "alloy": ["/var/run/docker.sock:/var/run/docker.sock:ro"]}
        for path in services_folder().glob("*.yml"):
            mounted = [volume for volume in service_document(path.stem)["services"][path.stem].get("volumes") or [] if "docker.sock" in str(volume)]
            with self.subTest(service=path.stem):
                self.assertEqual(expected.get(path.stem, []), mounted)

    def test_the_code_location_reaches_the_socket_through_its_group_by_number_and_never_runs_as_root(self) -> None:
        service = self.code_location()["services"]["dagster_code_location"]
        self.assertEqual("10001:10001", service["user"])
        self.assertEqual(["${DOCKER_SOCKET_GID:?write the host settings first}", "20105"], service["group_add"])
        self.assertEqual([{"path": "host.env", "required": False}, {"path": "heavy.env", "required": True}], service["env_file"], "paths of the project folder")

    def test_the_code_location_reaches_the_k3s_api_on_the_host_with_the_service_account_files_as_secrets(self) -> None:
        document = self.code_location()
        service = document["services"]["dagster_code_location"]
        self.assertEqual(["k3s_api:host-gateway"], service["extra_hosts"])
        self.assertEqual({"k3s_token", "k3s_ca"}, set(service["secrets"]) & {"k3s_token", "k3s_ca"})
        self.assertEqual(f"{HOST_SETTINGS['SECRETS_DIR']}/k3s/dagster.token", document["secrets"]["k3s_token"]["file"])
        self.assertEqual(f"{HOST_SETTINGS['SECRETS_DIR']}/k3s/ca.crt", document["secrets"]["k3s_ca"]["file"])
        written = file_model(snapshot(), "compose/services/dagster_code_location.yml")["secrets"]
        self.assertEqual("${SECRETS_DIR:?render the host settings first}/k3s/dagster.token", written["k3s_token"]["file"])
        self.assertEqual("${SECRETS_DIR:?render the host settings first}/k3s/ca.crt", written["k3s_ca"]["file"])

    def test_the_socket_in_another_service_is_named(self) -> None:
        document = copy.deepcopy(service_document("postgres"))
        document["services"]["postgres"]["volumes"].append(DOCKER_SOCKET)
        self.assertIn("named volumes", service_problems("postgres", document)[0])

    def test_any_other_host_path_or_a_changed_socket_mount_in_the_code_location_is_named(self) -> None:
        for mount in ("/etc:/etc:ro", "/var/run:/var/run", "/var/run/docker.sock:/var/run/docker.sock:ro", "/var/run/docker.sock:/run/docker.sock"):
            with self.subTest(mount=mount):
                document = self.code_location()
                document["services"]["dagster_code_location"]["volumes"].append(mount)
                self.assertIn("named volumes", service_problems("dagster_code_location", document)[0])


CREDENTIAL_READERS = {
    "trino": ("trino", 20103),
    "replay": ("replay", 20104),
    "dagster_code_location": ("orchestrator", 20105),
    "spark_bronze": ("bronze", 20106),
    "spark_silver": ("silver", 20107),
    "spark_gold": ("gold", 20108),
    "spark_maintenance": ("maintenance", 20110),
    "spark_records": ("records", 20111),
    "spark_stream": ("stream", 20109),
}
EXTRA_GROUPS = {"dagster_code_location": [HOST_SETTINGS["DOCKER_SOCKET_GID"]]}
"""The services that read a credential folder, each bound to its folder and its workload group. The table is fixed here, not derived from the mount, so a
change of folder and group together is still a change this test names. A service has exactly its own entry and nothing else; a service that is not in the
table has no credential folder and no workload group. ``EXTRA_GROUPS`` is the one group, as Compose resolves it from the host's synthetic settings, that a
reader may have besides its workload's: the code location also reaches the Docker socket through the socket's group (project standard)."""
ACCESS_ROOT = "/run/workload_access"
OWN_MOUNT = re.compile(r"[a-z][a-z0-9_]*:/run/workload_access:ro")


class Unresolvable(ValueError):
    """A field that the credential checks read holds a variable whose value the test cannot know."""


DEFAULTED = re.compile(r"\$\{[A-Za-z_][A-Za-z0-9_]*(?::-|-)([^${}]*)\}")
REQUIRED = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?:(?::\?|\?)[^${}]*)?\}|\$([A-Za-z_][A-Za-z0-9_]*)")
HOST_RENDERED_GROUPS = {"dagster_code_location": {"DOCKER_SOCKET_GID"}}
"""The variables that a service's user and group fields may name without a default, each rendered into the host settings file by the Ansible role from the
host itself (the group of the Docker socket). Their value is the host's, so each stands for one group that is not a workload group. No other field and no
other service may name a variable without a default."""


def resolve(text: str, rendered: frozenset[str] | set[str] = frozenset()) -> str:
    """The text with every Compose interpolation resolved as Compose resolves it: ``${VAR:-default}`` and ``${VAR-default}`` take their default (the innermost
    first), and ``${VAR}``, ``$VAR``, ``${VAR:?message}`` and ``${VAR?message}`` are refused unless the variable is one of ``rendered``, which stands for the
    host's own value. Any other use of ``$`` is refused."""
    previous = None
    while previous != text:
        previous, text = text, DEFAULTED.sub(lambda match: match.group(1), text)

    def required(match: re.Match[str]) -> str:
        name = match.group(1) or match.group(2)
        if name not in rendered:
            raise Unresolvable(text)
        return f"<{name}>"

    text = REQUIRED.sub(required, text)
    if "$" in text:
        raise Unresolvable(text)
    return text


def normal_path(source: str) -> str:
    """A bind source as Linux reads it: any run of slashes is one, ``.`` segments and a trailing slash are dropped, ``..`` is resolved lexically and
    ``/var/run`` is ``/run`` (the first is a link to the second on the host)."""
    normal = posixpath.normpath(re.sub(r"/+", "/", source.strip()))
    return "/run" + normal.removeprefix("/var/run") if normal == "/var/run" or normal.startswith("/var/run/") else normal


def credential_folder(source: str) -> str | None:
    """The folder under ``/run/workload_access/`` that a resolved bind source names: the empty text for the root itself and None for a path outside it."""
    normal = normal_path(source)
    if normal == ACCESS_ROOT:
        return ""
    return normal.removeprefix(f"{ACCESS_ROOT}/") if normal.startswith(f"{ACCESS_ROOT}/") else None


def includes_credential_root(source: str) -> bool:
    """Whether a resolved bind source is a folder above ``/run/workload_access``, such as ``/run`` or ``/``, which holds the credential root inside it."""
    normal = normal_path(source)
    return ACCESS_ROOT.startswith(normal.rstrip("/") + "/")


def volume_source(entry: object) -> str:
    """The source of a volume entry, short or long form, as written. The short form is cut at its first colon outside a variable."""
    if isinstance(entry, dict):
        return str(entry.get("source", ""))
    depth, text = 0, str(entry)
    for index, character in enumerate(text):
        depth += character == "{"
        depth -= character == "}"
        if character == ":" and depth == 0:
            return text[:index]
    return text


def named_source(source: str) -> bool:
    """Whether a volume source names a volume of the project rather than a host path, as Compose reads the short form."""
    return re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", source) is not None


def field_place(name: str, field: str) -> str:
    """``file:line`` of the first line of the staged service file ``name`` that writes ``field`` (line 0 when it writes none): the place of a refusal,
    never the field's text."""
    path = compose() / "services" / f"{name}.yml"
    lines = path.read_text().splitlines() if path.is_file() else []
    key = {"the user": "user", "a group_add entry": "group_add"}.get(field, "volumes")
    return f"compose/services/{name}.yml:{next((number for number, line in enumerate(lines, start=1) if line.strip().startswith(f'{key}:')), 0)}"


def resolved_access(name: str, document: dict[str, Any], found: list[str]) -> tuple[str, list[str], list[tuple[str, str]]]:
    """The user, the groups and each volume entry's resolved source (with the entry as written) of the service ``name`` of ``document``, as Compose
    resolves them with the host's synthetic settings: for the snapshot's own service, from Compose's full model (``compose_model``, every file and every
    settings source of the project); for a planted copy, from a render of that service (``compose_resolved``). A field that names a variable with no
    default, other than a host-rendered group variable of its own service, is left out and named in ``found`` by its place, never by its text. A named
    volume counts by the device that the document declares for it."""
    service = document["services"][name]
    rendered = HOST_RENDERED_GROUPS.get(name, set())
    declared = document.get("volumes") or {}

    def resolvable(text: str, field: str, allowed: set[str] | frozenset[str] = frozenset()) -> bool:
        try:
            resolve(text, allowed)
        except Unresolvable:
            found.append(f"{field_place(name, field)}: {name}: {field}: this field must be a literal or a resolvable default")
            return False
        return True

    kept = []
    for index, entry in enumerate(service.get("volumes") or []):
        source = volume_source(entry)
        if resolvable(str(((declared.get(source) or {}).get("driver_opts") or {}).get("device", "")) if source in declared else source, "a volume source"):
            kept.append(index)
    entries = [service["volumes"][index] for index in kept]
    user = str(service.get("user", ""))
    groups = [str(group) for group in service.get("group_add") or [] if resolvable(str(group), "a group_add entry", rendered)]
    user_resolves = resolvable(user, "the user", rendered)
    if document == service_document(name):
        full = compose_model(snapshot())
        resolved = dict(full["services"][name])
        resolved["volumes"] = [(resolved.get("volumes") or [])[index] for index in kept]
        resolved["group_add"] = [
            group for group, written in zip(resolved.get("group_add") or [], service.get("group_add") or [], strict=True) if str(written) in groups
        ]
        resolved["user"] = resolved.get("user", "") if user_resolves else ""
        devices = full.get("volumes") or {}
    else:
        fields: dict[str, Any] = {"image": "example.invalid/access@sha256:" + "0" * 64, "group_add": groups, "volumes": entries}
        if user_resolves and user:
            fields["user"] = user
        sources = {volume_source(entry) for entry in entries}
        volumes = {source: declared.get(source) or {} for source in sorted(sources) if source in declared or named_source(source)}
        resolved, devices = compose_resolved(snapshot(), name, fields, volumes)
    mounts = []
    for entry, written in zip(resolved.get("volumes") or [], entries, strict=True):
        source = str(entry.get("source", ""))
        if entry.get("type") == "volume":
            source = str(((devices.get(source) or {}).get("driver_opts") or {}).get("device", ""))
        mounts.append((source, short_volume(written)))
    return str(resolved.get("user", "")), [str(group) for group in resolved.get("group_add") or []], mounts


def access_problems(name: str, document: dict[str, Any]) -> list[str]:
    """Each way that one service departs from the table of credential readers: a folder or a workload group that is not its own, or its own written wrongly,
    or a field that the check needs and cannot resolve. The values are Compose's own (``resolved_access``): a variable that the host's settings give is
    read as the host gives it, never as the default written beside it. Each problem names the service file's line and a fixed reason: a folder is named
    only when it is a workload of the project's fixed list (``PROJECT_WORKLOAD_GIDS``), never by the text that the file writes."""
    own = CREDENTIAL_READERS.get(name)
    found: list[str] = []
    user, supplementary, sources = resolved_access(name, document, found)
    mounted, groups, account = (f"{field_place(name, field)}: {name}" for field in ("a volume source", "a group_add entry", "the user"))
    mounts = []
    for source, entry in sources:
        if (folder := credential_folder(source)) is not None:
            mounts.append((folder, entry))
        elif includes_credential_root(source):
            found.append(f"{mounted}: mounts a folder that includes the credential root {ACCESS_ROOT}")
    for folder, entry in mounts:
        if own is None:
            found.append(f"{mounted}: is not in the table of services that may read a credential folder and mounts one")
        elif folder != own[0]:
            other = folder if folder in PROJECT_WORKLOAD_GIDS else "the whole folder" if not folder else "a folder that no workload has"
            found.append(f"{mounted}: may read only the credential folder of {own[0]}, not {other}")
        elif not OWN_MOUNT.fullmatch(entry):
            found.append(f"{mounted}: the credential folder of {own[0]} must be mounted read-only at /run/workload_access")
    if own is not None and own[0] not in [folder for folder, _ in mounts]:
        found.append(f"{mounted}: must mount the credential folder of {own[0]}")
    primary = user.partition(":")[2]
    workload_groups = {str(group) for group in PROJECT_WORKLOAD_GIDS.values()}
    if own is None:
        if workload_groups & {primary, *supplementary}:
            found.append(f"{groups}: is not in the table of services that may read a credential folder and runs in a workload group")
    else:
        if sorted(supplementary) != sorted([str(own[1]), *EXTRA_GROUPS.get(name, [])]):
            found.append(f"{groups}: must run in the group {own[1]} of the workload {own[0]} and in no other group but {EXTRA_GROUPS.get(name, 'none')}")
        if primary in workload_groups:
            found.append(f"{account}: must not take a workload group as its primary group")
    return found


class WorkloadAccessTest(unittest.TestCase):
    """A service that reads a workload's short-lived AWS credentials mounts that workload's folder read-only and runs in its group: the helper writes the
    folder for root and the workload's group, mode 0750, and the credentials 0640, so a container outside the group cannot read them."""

    def replay(self) -> dict[str, Any]:
        return copy.deepcopy(service_document("replay"))

    def test_every_service_with_a_credential_folder_mounts_it_read_only_and_runs_in_its_group_and_no_other_does_either(self) -> None:
        readers = []
        for path in sorted(services_folder().glob("*.yml")):
            with self.subTest(service=path.stem):
                self.assertEqual([], access_problems(path.stem, service_document(path.stem)))
            if "/run/workload_access/" in path.read_text():
                readers.append(path.stem)
        self.assertEqual(sorted(CREDENTIAL_READERS), readers)

    def test_the_replay_runs_under_an_init_process_so_a_stop_before_its_handler_is_set_ends_it_at_once(self) -> None:
        self.assertIs(True, service_document("replay")["services"]["replay"].get("init"))

    def test_the_fixed_table_agrees_with_the_project_workload_groups(self) -> None:
        for name, (workload, group) in CREDENTIAL_READERS.items():
            self.assertEqual(group, PROJECT_WORKLOAD_GIDS[workload], name)

    def test_the_code_location_reads_the_orchestrator_credentials_through_the_same_interface_as_the_other_readers(self) -> None:
        document = service_document("dagster_code_location")
        service = document["services"]["dagster_code_location"]
        self.assertEqual("/etc/workload_access/client_config", service["environment"]["AWS_CONFIG_FILE"])
        self.assertEqual("true", service["environment"]["AWS_EC2_METADATA_DISABLED"])
        self.assertIn("workload_access_orchestrator:/run/workload_access:ro", service["volumes"])
        self.assertEqual({"source": "dagster_aws_client_config", "target": "/etc/workload_access/client_config"}, service["configs"][-1])
        self.assertEqual("/etc/workload_access/client_config", document["configs"]["dagster_aws_client_config"]["file"])
        self.assertEqual("/run/workload_access/orchestrator", document["volumes"]["workload_access_orchestrator"]["driver_opts"]["device"])
        written = file_model(snapshot(), "compose/services/dagster_code_location.yml")
        self.assertEqual("${AWS_CLIENT_CONFIG_FILE:-/etc/workload_access/client_config}", written["configs"]["dagster_aws_client_config"]["file"])
        self.assertEqual(
            "${ORCHESTRATOR_ACCESS_DIR:-/run/workload_access/orchestrator}", written["volumes"]["workload_access_orchestrator"]["driver_opts"]["device"]
        )

    def test_the_socket_group_is_the_only_group_besides_the_workload_s_that_a_reader_may_have(self) -> None:
        document = copy.deepcopy(service_document("dagster_code_location"))
        service = document["services"]["dagster_code_location"]
        service["group_add"] = [*service["group_add"], "20107"]
        self.assertEqual(1, len(access_problems("dagster_code_location", document)))
        service["group_add"] = ["${DOCKER_SOCKET_GID:?write the host settings first}"]
        self.assertEqual(1, len(access_problems("dagster_code_location", document)))

    def test_a_group_that_the_host_settings_give_is_read_as_compose_gives_it_and_never_as_the_default_written_beside_it(self) -> None:
        """Compose resolves ``${DOCKER_SOCKET_GID:-20104}`` to the host's socket group, so the replay would run outside its workload group."""
        document = self.replay()
        document["services"]["replay"]["group_add"] = ["${DOCKER_SOCKET_GID:-20104}"]
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("must run in the group 20104", problems[0])
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            replay = ansible.parent / "compose" / "services" / "replay.yml"
            original = replay.read_text()
            track(replay, original.replace('group_add: ["20104"]', 'group_add: ["${DOCKER_SOCKET_GID:-20104}"]', 1))
            replay.write_text(original)
            name = "test_every_service_with_a_credential_folder_mounts_it_read_only_and_runs_in_its_group_and_no_other_does_either"
            with self.assertRaises(AssertionError):
                getattr(WorkloadAccessTest(name), name)()

    def test_a_group_that_a_settings_file_of_the_full_model_gives_is_read_from_the_full_model(self) -> None:
        """A variable that only the whole project sets (a ``.env`` beside an included file, or an include's ``env_file``) gives the replay group 20999 in
        Compose's model; a render of the service alone would read the default written beside it."""
        for form in ("a .env beside the included file", "an include's env_file"):
            with self.subTest(form=form), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                folder = ansible.parent / "compose"
                replay = folder / "services" / "replay.yml"
                track(replay, replay.read_text().replace('group_add: ["20104"]', 'group_add: ["${PLANTED_GROUP:-20104}"]', 1))
                if form == "a .env beside the included file":
                    track(folder / "services" / ".env", "PLANTED_GROUP=20999\n")
                else:
                    track(folder / "services" / "planted.env", "PLANTED_GROUP=20999\n")
                    root = folder / "compose.yml"
                    text = root.read_text().replace("  - services/replay.yml\n", "  - path: services/replay.yml\n    env_file: services/planted.env\n", 1)
                    track(root, text)
                self.assertEqual(["20999"], [str(group) for group in compose_model(snapshot())["services"]["replay"]["group_add"]])
                problems = access_problems("replay", service_document("replay"))
                self.assertEqual(1, len(problems), problems)
                self.assertIn("must run in the group 20104", problems[0])

    def test_a_staged_wrong_credential_folder_is_named_by_its_file_and_line_and_never_by_the_folder_it_names(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            replay = ansible.parent / "compose" / "services" / "replay.yml"
            original = replay.read_text()
            self.assertIn("/run/workload_access/replay}", original)
            track(replay, original.replace("/run/workload_access/replay}", "/run/workload_access/plantedsecretvalue}", 1))
            replay.write_text(original)
            problems = access_problems("replay", service_document("replay"))
        self.assertTrue(problems, "the wrong folder is not named")
        self.assertNotIn("plantedsecretvalue", "\n".join(problems))
        for problem in problems:
            self.assertRegex(problem, r"^compose/services/replay\.yml:[0-9]+: replay: ")

    def test_a_field_that_does_not_resolve_is_named_by_its_file_and_line_and_never_by_its_text(self) -> None:
        document = self.replay()
        document["services"]["replay"]["group_add"] = ["${plantedsecretvalue}"]
        problems = access_problems("replay", document)
        unresolvable = [problem for problem in problems if "this field must be a literal or a resolvable default" in problem]
        self.assertEqual(1, len(unresolvable), problems)
        self.assertRegex(unresolvable[0], r"^compose/services/replay\.yml:[1-9][0-9]*: ")
        self.assertNotIn("plantedsecretvalue", "\n".join(problems))

    def test_a_folder_and_group_changed_together_is_named(self) -> None:
        document = self.replay()
        service = document["services"]["replay"]
        service["group_add"] = [str(PROJECT_WORKLOAD_GIDS["silver"])]
        service["volumes"] = [str(entry).replace("workload_access_replay", "workload_access_silver") for entry in service["volumes"]]
        document["volumes"] = {"workload_access_silver": {"driver_opts": {"device": "${SILVER_ACCESS_DIR:-/run/workload_access/silver}"}}}
        problems = access_problems("replay", document)
        self.assertEqual(3, len(problems), problems)
        self.assertIn("may read only the credential folder of replay, not silver", problems[0])

    def test_a_missing_group_another_group_or_a_writable_mount_is_named(self) -> None:
        for change in ("no group", "other group", "extra group", "writable", "no mount"):
            document = self.replay()
            service = document["services"]["replay"]
            if change == "no group":
                del service["group_add"]
            elif change == "other group":
                service["group_add"] = [str(PROJECT_WORKLOAD_GIDS["silver"])]
            elif change == "extra group":
                service["group_add"] = [*service["group_add"], str(PROJECT_WORKLOAD_GIDS["silver"])]
            elif change == "writable":
                service["volumes"] = [str(entry).removesuffix(":ro") for entry in service["volumes"]]
            else:
                service["volumes"] = [entry for entry in service["volumes"] if "workload_access" not in entry]
            with self.subTest(change=change):
                self.assertEqual(1, len(access_problems("replay", document)))

    def test_the_reviewers_case_a_second_credential_folder_and_another_workload_group_as_the_primary_group_is_named(self) -> None:
        document = self.replay()
        service = document["services"]["replay"]
        service["user"] = f"10003:{PROJECT_WORKLOAD_GIDS['silver']}"
        service["volumes"] = [*service["volumes"], "/run/workload_access/silver/:/run/workload_access/silver:ro"]
        problems = access_problems("replay", document)
        self.assertEqual(2, len(problems), problems)
        self.assertIn("not silver", problems[0])
        self.assertIn("primary group", problems[1])

    def test_a_second_credential_folder_in_any_written_form_is_named(self) -> None:
        long_form = {"type": "bind", "source": "/run/workload_access/silver/", "target": "/elsewhere", "read_only": True}
        for label, entry in (
            ("short form", "/run/workload_access/silver:/elsewhere:ro"),
            ("trailing slash", "/run/workload_access/silver/:/elsewhere:ro"),
            ("two trailing slashes", "/run/workload_access/silver//:/elsewhere:ro"),
            ("dots", "/run/workload_access/replay/../silver:/elsewhere:ro"),
            ("variable default", "${SILVER_ACCESS_DIR:-/run/workload_access/silver/}:/elsewhere:ro"),
            ("long form", long_form),
            ("the whole folder", "/run/workload_access:/elsewhere:ro"),
            ("the whole folder with a slash", "/run/workload_access/:/elsewhere"),
        ):
            with self.subTest(form=label):
                document = self.replay()
                document["services"]["replay"]["volumes"].append(entry)
                problems = access_problems("replay", document)
                self.assertEqual(1, len(problems), problems)
                self.assertIn("may read only the credential folder of replay", problems[0])

    def test_a_second_credential_folder_as_a_named_volume_with_a_trailing_slash_is_named(self) -> None:
        document = self.replay()
        document["services"]["replay"]["volumes"].append("workload_access_other:/elsewhere:ro")
        document["volumes"]["workload_access_other"] = {
            "driver_opts": {"type": "none", "o": "bind", "device": "${OTHER_ACCESS_DIR:-/run/workload_access/trino/}"}
        }
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("not trino", problems[0])

    def test_the_own_folder_written_with_a_trailing_slash_or_dots_is_still_its_own_folder(self) -> None:
        for device in ("${REPLAY_ACCESS_DIR:-/run/workload_access/replay/}", "/run/workload_access/replay//", "/run/workload_access/silver/../replay"):
            with self.subTest(device=device):
                document = self.replay()
                document["volumes"]["workload_access_replay"]["driver_opts"]["device"] = device
                self.assertEqual([], access_problems("replay", document))

    def test_the_own_folder_mounted_a_second_time_is_named_and_the_control_passes(self) -> None:
        document = self.replay()
        self.assertEqual([], access_problems("replay", document))
        document["services"]["replay"]["volumes"].append("/run/workload_access/replay/:/elsewhere:ro")
        self.assertEqual(1, len(access_problems("replay", document)))

    def test_the_reviewers_two_plants_a_double_slash_source_and_a_primary_group_given_as_a_default_are_named(self) -> None:
        document = self.replay()
        document["services"]["replay"]["volumes"].append("//run/workload_access/silver/:/elsewhere:ro")
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("not silver", problems[0])
        document = self.replay()
        document["services"]["replay"]["user"] = "10003:${TEST_PRIMARY_GID:-20104}"
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("primary group", problems[0])

    def test_a_bind_source_is_read_as_linux_reads_a_path(self) -> None:
        for label, source in (
            ("slashes and a dot", "/run//workload_access/./silver"),
            ("three slashes", "///run/workload_access///silver//"),
            ("dots and a parent", "/run/workload_access/replay/../silver/."),
            ("a parent above the root", "/run/workload_access/../workload_access/silver"),
            ("a variable default with slashes", "${X:-//run/workload_access//silver}"),
            ("a default in the middle", "/run/workload_access/${X-silver}"),
            ("a nested default", "${A:-${B:-/run/workload_access/silver}}"),
            ("a default followed by a path", "${DIR:-/run/workload_access}/silver"),
        ):
            for form in ("short", "long", "named"):
                with self.subTest(source=label, form=form):
                    document = self.replay()
                    if form == "short":
                        document["services"]["replay"]["volumes"].append(f"{source}:/elsewhere:ro")
                    elif form == "long":
                        document["services"]["replay"]["volumes"].append({"type": "bind", "source": source, "target": "/elsewhere"})
                    else:
                        document["services"]["replay"]["volumes"].append("other:/elsewhere:ro")
                        document["volumes"]["other"] = {"driver_opts": {"type": "none", "o": "bind", "device": source}}
                    problems = access_problems("replay", document)
                    self.assertEqual(1, len(problems), problems)
                    self.assertIn("may read only the credential folder of replay, not silver", problems[0])

    def test_the_own_folder_in_these_forms_is_still_its_own_folder_and_a_path_outside_the_root_is_no_folder(self) -> None:
        for source in (
            "//run//workload_access/./replay/",
            "${X:-/run/workload_access/silver/../replay}",
            "/run/workload_access_other/silver",
            "/run/workload_accesssilver",
        ):
            with self.subTest(source=source):
                document = self.replay()
                document["volumes"]["workload_access_replay"]["driver_opts"]["device"] = source
                expected = [] if "replay" in source else ["must mount the credential folder of replay"]
                self.assertEqual(expected, [problem.split(": replay: ", 1)[1] for problem in access_problems("replay", document)])

    def test_a_group_given_as_a_default_is_read_as_its_default_in_user_and_group_add(self) -> None:
        for label, field, value, expected in (
            ("a default in group_add", "group_add", ["20104", "${X-20107}"], "must run in the group 20104"),
            ("a colon default in group_add", "group_add", ["20104", "${X:-20107}"], "must run in the group 20104"),
            ("a nested default", "group_add", ["20104", "${X:-${Y:-20107}}"], "must run in the group 20104"),
            ("the other group in place of its own", "group_add", ["${X-20107}"], "must run in the group 20104"),
            ("a primary group", "user", "10003:${X-20107}", "must not take a workload group as its primary group"),
            ("a primary group with a colon default", "user", "${U:-10003}:${G:-20104}", "must not take a workload group as its primary group"),
        ):
            with self.subTest(case=label):
                document = self.replay()
                document["services"]["replay"][field] = value
                problems = access_problems("replay", document)
                self.assertEqual(1, len(problems), problems)
                self.assertIn(expected, problems[0])

    def test_a_default_that_is_the_own_value_passes_so_the_forms_are_not_refused_for_being_forms(self) -> None:
        document = self.replay()
        document["services"]["replay"]["user"] = "${U:-10003}:${G-10003}"
        document["services"]["replay"]["group_add"] = ["${X:-20104}"]
        self.assertEqual([], access_problems("replay", document))

    def test_a_variable_with_no_default_in_user_group_add_or_a_bind_source_is_refused_as_not_resolvable(self) -> None:
        forms = ("${X}", "$X", "${X:?no value}", "${X?no value}", "${X:+20104}", "$${X}", "20${X}")
        for form in forms:
            for field in ("user", "group_add", "volume source"):
                with self.subTest(form=form, field=field):
                    document = self.replay()
                    service = document["services"]["replay"]
                    if field == "user":
                        service["user"] = f"10003:{form}"
                    elif field == "group_add":
                        service["group_add"] = [form]
                    else:
                        service["volumes"].append(f"{form}/silver:/elsewhere:ro")
                    problems = access_problems("replay", document)
                    unresolvable = [problem for problem in problems if "this field must be a literal or a resolvable default" in problem]
                    self.assertEqual(1, len(unresolvable), problems)

    def test_only_the_host_rendered_group_variable_of_its_own_service_may_have_no_default(self) -> None:
        code_location = copy.deepcopy(service_document("dagster_code_location"))
        self.assertEqual([], access_problems("dagster_code_location", code_location))
        for variable in HOST_RENDERED_GROUPS["dagster_code_location"]:
            self.assertIn(f"{variable}=", (compose().parent / "ansible" / "roles" / "compose_stack" / "tasks" / "render_environment.yml").read_text())
        code_location["services"]["dagster_code_location"]["group_add"] = ["20105", "${OTHER_GID:?no value}"]
        problems = access_problems("dagster_code_location", code_location)
        self.assertEqual(1, len([problem for problem in problems if "this field must be a literal or a resolvable default" in problem]), problems)
        document = self.replay()
        document["services"]["replay"]["group_add"] = ["20104", "${DOCKER_SOCKET_GID:?no value}"]
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("this field must be a literal or a resolvable default", problems[0])

    def test_a_bind_of_a_folder_that_includes_the_credential_root_is_named_for_every_service_in_every_form(self) -> None:
        for source in (
            "/run",
            "/run/",
            "//run//",
            "/",
            "//",
            "/run/.",
            "/run/workload_access/..",
            "/run/workload_access/replay/../..",
            "${X:-/run}",
            "/var/run",
            "/var/run/",
        ):
            for name, form in (("replay", "short"), ("replay", "long"), ("replay", "named"), ("postgres", "short"), ("postgres", "long")):
                with self.subTest(source=source, service=name, form=form):
                    document = copy.deepcopy(service_document(name))
                    if form == "short":
                        document["services"][name]["volumes"].append(f"{source}:/elsewhere:ro")
                    elif form == "long":
                        document["services"][name]["volumes"].append({"type": "bind", "source": source, "target": "/elsewhere", "read_only": True})
                    else:
                        document["services"][name]["volumes"].append("other:/elsewhere:ro")
                        document["volumes"]["other"] = {"driver_opts": {"type": "none", "o": "bind", "device": source}}
                    problems = access_problems(name, document)
                    self.assertEqual(1, len(problems), problems)
                    self.assertIn("includes the credential root", problems[0])

    def test_var_run_is_the_same_folder_as_run_so_a_credential_folder_under_it_is_named(self) -> None:
        document = self.replay()
        document["services"]["replay"]["volumes"].append("/var/run/workload_access/silver:/elsewhere:ro")
        problems = access_problems("replay", document)
        self.assertEqual(1, len(problems), problems)
        self.assertIn("not silver", problems[0])
        document = self.replay()
        document["volumes"]["workload_access_replay"]["driver_opts"]["device"] = "/var/run/workload_access/replay"
        self.assertEqual([], access_problems("replay", document))

    def test_a_bind_beside_the_credential_root_or_elsewhere_under_run_is_not_named(self) -> None:
        for source in (
            "/runner",
            "/run/workload_accessible",
            "/run/containerd/containerd.sock",
            "/var/run/docker.sock",
            "/var/run/tailscale",
            "/proc",
            "/etc",
            "./run",
        ):
            with self.subTest(source=source):
                document = copy.deepcopy(service_document("postgres"))
                document["services"]["postgres"]["volumes"].append(f"{source}:/elsewhere:ro")
                self.assertEqual([], access_problems("postgres", document))

    def test_a_service_that_is_not_in_the_table_has_no_credential_folder_and_no_workload_group(self) -> None:
        changes: tuple[tuple[str, Callable[[dict[str, Any]], object]], ...] = (
            ("a bind of a folder", lambda service: service["volumes"].append("/run/workload_access/replay/:/elsewhere:ro")),
            ("the whole folder", lambda service: service["volumes"].append({"type": "bind", "source": "/run/workload_access", "target": "/elsewhere"})),
            ("a supplementary group", lambda service: service.update(group_add=[str(PROJECT_WORKLOAD_GIDS["replay"])])),
            ("a primary group", lambda service: service.update(user=f"999:{PROJECT_WORKLOAD_GIDS['trino']}")),
        )
        for label, change in changes:
            with self.subTest(change=label):
                document = copy.deepcopy(service_document("postgres"))
                self.assertEqual([], access_problems("postgres", document))
                change(document["services"]["postgres"])
                problems = access_problems("postgres", document)
                self.assertEqual(1, len(problems), problems)
                self.assertIn("not in the table", problems[0])


class ProjectImageTest(unittest.TestCase):
    """Each Compose service of a project image reads the digest of the pin file, and no service names a local tag."""

    def project_services(self) -> dict[str, str]:
        found: dict[str, str] = {}
        for path in sorted(services_folder().glob("*.yml")):
            (service,) = service_document(path.stem)["services"].values()
            if str(service["image"]).startswith("${"):
                found[path.stem] = str(service["image"])
        return found

    def complete_pins(self) -> dict[str, dict[str, str]]:
        repository = "example/project_images"
        return {
            image["name"]: {
                "tag": f"{repository}:{image['name']}-{image['tag'].partition(':')[2]}-0123456789ab",
                "digest": f"{repository}@sha256:{str(index) * 64}",
            }
            for index, image in enumerate(staged_images(), start=1)
        }

    def test_every_image_of_the_list_is_named_by_a_service_and_every_project_setting_is_one_of_the_list(self) -> None:
        used = {PROJECT_IMAGE.match(image).group(1) for image in self.project_services().values()}  # type: ignore[union-attr]
        self.assertEqual(project_variables(), used)

    def test_each_project_service_reads_its_own_image_and_no_other_service_reads_one(self) -> None:
        self.assertEqual(PROJECT_SERVICE_IMAGES, {service: PROJECT_IMAGE.match(image).group(1) for service, image in self.project_services().items()})  # type: ignore[union-attr]

    def test_the_settings_that_the_group_commands_keep_out_of_the_shell_are_the_ones_that_the_services_read(self) -> None:
        self.assertEqual(project_variables(), set(groups.PROJECT_IMAGE_SETTINGS))
        self.assertEqual(project_variables(), set(PROJECT_SERVICE_IMAGES.values()))

    def test_the_rendered_setting_of_every_project_service_is_the_digest_of_that_service_s_own_pin_and_no_service_names_a_tag_of_the_project(self) -> None:
        found = self.complete_pins()
        rendered = dict(line.split("=", 1) for line in pins.render_environment(found, [image["name"] for image in staged_images()]).splitlines())
        self.assertEqual(len(found), len({value["digest"] for value in found.values()}), "each pin has its own digest, so a wrong binding is seen")
        for service, image in self.project_services().items():
            variable = PROJECT_IMAGE.match(image).group(1)  # type: ignore[union-attr]
            with self.subTest(service=service):
                self.assertEqual(found[PROJECT_SERVICE_IMAGES[service].removeprefix("IMAGE_").lower()]["digest"], rendered[variable])
        for path in sorted(services_folder().glob("*.yml")):
            (service,) = service_document(path.stem)["services"].values()
            with self.subTest(file=path.name):
                self.assertNotIn("surgical-risk-", str(service["image"]))
                self.assertNotIn("build", service)

    def test_a_tracked_pin_file_with_entries_gives_every_project_service_its_own_digest(self) -> None:
        found = pins.load(compose() / "image_pins.yml")
        if not found:
            self.skipTest("nothing was pushed yet: the pin file is empty")
        rendered = dict(line.split("=", 1) for line in pins.render_environment(found, [image["name"] for image in staged_images()]).splitlines())
        for service, image in self.project_services().items():
            with self.subTest(service=service):
                variable = PROJECT_IMAGE.match(image).group(1)  # type: ignore[union-attr]
                self.assertEqual(found[PROJECT_SERVICE_IMAGES[service].removeprefix("IMAGE_").lower()]["digest"], rendered[variable])


class PlantedDefectTest(unittest.TestCase):
    def good(self) -> dict[str, Any]:
        return copy.deepcopy(service_document("postgres"))

    def defect(self, mutate: Any) -> list[str]:
        document = self.good()
        mutate(document, document["services"]["postgres"])
        return service_problems("postgres", document)

    def test_the_real_postgres_file_has_no_problem(self) -> None:
        self.assertEqual([], service_problems("postgres", self.good()))

    def test_a_missing_mem_limit_is_named(self) -> None:
        problems = self.defect(lambda _document, service: service.pop("mem_limit"))
        self.assertEqual(1, len(problems))
        self.assertIn("mem_limit", problems[0])

    def test_a_typed_mem_limit_is_refused_so_a_limit_is_never_typed_twice(self) -> None:
        for value in ("1g", "1024m", "${MEM_LIMIT_POSTGRES:-1024m}", "${MEM_LIMIT_OTHER:?x}", "${MEM_LIMIT_POSTGRES}"):
            with self.subTest(value=value):
                problems = self.defect(lambda _document, service, value=value: service.update(mem_limit=value))
                self.assertEqual(1, len(problems))
                self.assertIn("mem_limit", problems[0])

    def project_defect(self, name: str, mutate: Any) -> list[str]:
        document = copy.deepcopy(service_document(name))
        mutate(document, document["services"][name])
        return service_problems(name, document)

    def test_a_project_image_must_come_from_the_pin_file_setting_and_never_from_a_local_tag_a_built_name_or_another_setting(self) -> None:
        good = "${IMAGE_DAGSTER:?render the image pins first}"
        self.assertEqual([], self.project_defect("dagster_webserver", lambda _document, service: service.update(image=good)))
        for image in (
            "surgical-risk-dagster:1.13.31",
            "surgical-risk-dagster",
            "${IMAGE_DAGSTER}",
            "${IMAGE_OTHER:?render the image pins first}",
            "${IMAGE_DAGSTER:-surgical-risk-dagster:1}",
            "${MEM_LIMIT_POSTGRES:?render the image pins first}",
            "other-dagster:1.13.31",
        ):
            with self.subTest(image=image):
                problems = self.project_defect("dagster_webserver", lambda _document, service, image=image: service.update(image=image))
                self.assertEqual(1, len(problems))
                self.assertIn("image", problems[0])

    def test_a_service_bound_to_the_pin_of_another_image_is_named_and_so_is_a_service_that_has_no_project_image_but_reads_one(self) -> None:
        for name, wrong in (
            ("dagster_webserver", "IMAGE_SPARK"),
            ("dagster_daemon", "IMAGE_REPLAY"),
            ("dagster_code_location", "IMAGE_SPARK"),
            ("replay", "IMAGE_DAGSTER"),
            ("spark_silver", "IMAGE_DAGSTER"),
        ):
            with self.subTest(service=name):
                problems = self.project_defect(name, lambda _document, service, wrong=wrong: service.update(image=f"${{{wrong}:?render the image pins first}}"))
                self.assertEqual(1, len(problems))
                self.assertIn("its own pin", problems[0])
        problems = self.defect(lambda _document, service: service.update(image="${IMAGE_SPARK:?render the image pins first}"))
        self.assertEqual(1, len(problems))
        self.assertIn("uses no project image", problems[0])

    def test_a_service_that_builds_an_image_on_the_host_is_named(self) -> None:
        problems = self.defect(lambda _document, service: service.update(build={"context": "../..", "dockerfile": "x/Dockerfile"}))
        self.assertEqual(1, len(problems))
        self.assertIn("builds", problems[0])

    def test_an_image_without_a_digest_or_with_latest_is_named(self) -> None:
        for image in ("postgres:18.7", "postgres@sha256:" + "a" * 64, "postgres:latest@sha256:" + "a" * 64, "postgres:18.7@sha256:abc"):
            with self.subTest(image=image):
                problems = self.defect(lambda _document, service, image=image: service.update(image=image))
                self.assertEqual(1, len(problems))
                self.assertIn("image", problems[0])

    def test_a_missing_or_other_platform_is_named(self) -> None:
        for mutate in (lambda _d, s: s.pop("platform"), lambda _d, s: s.update(platform="linux/arm64")):
            problems = self.defect(mutate)
            self.assertEqual(1, len(problems))
            self.assertIn("platform", problems[0])

    def test_a_healthcheck_missing_any_field_is_named(self) -> None:
        for field in HEALTHCHECK_FIELDS:
            with self.subTest(field=field):
                problems = self.defect(lambda _document, service, field=field: service["healthcheck"].pop(field))
                self.assertEqual(1, len(problems))
                self.assertIn("healthcheck", problems[0])

    def test_a_restart_policy_that_does_not_restart_is_named(self) -> None:
        for mutate in (lambda _d, s: s.pop("restart"), lambda _d, s: s.update(restart="no")):
            problems = self.defect(mutate)
            self.assertEqual(1, len(problems))
            self.assertIn("restart", problems[0])

    def test_a_gated_service_that_docker_restarts_on_its_own_is_named_and_the_list_is_every_service_that_uses_the_lake(self) -> None:
        self.assertEqual({"trino", "replay", "dagster_code_location", "dagster_daemon", "dagster_webserver", "spark_stream"}, set(gated_services()))
        self.assertEqual(set(groups.GATED_SERVICES), set(gated_services()))
        for name in sorted(gated_services()):
            for policy in ("unless-stopped", "always", "on-failure", None):
                with self.subTest(name=name, policy=policy):
                    document = copy.deepcopy(service_document(name))
                    service = document["services"][name]
                    if policy is None:
                        service.pop("restart")
                    else:
                        service["restart"] = policy
                    self.assertEqual(
                        [f"{name}: a service that uses the lake starts only from the gated start, so its restart must be no"],
                        [problem for problem in service_problems(name, document) if "restart" in problem],
                    )

    def test_a_port_on_every_address_or_the_host_network_is_named(self) -> None:
        for port in ("5432:5432", "0.0.0.0:5432:5432", "${POSTGRES_HOST_PORT:-5432}:5432"):
            with self.subTest(port=port):
                problems = self.defect(lambda _document, service, port=port: service.update(ports=[port]))
                self.assertEqual(1, len(problems))
                self.assertIn("127.0.0.1", problems[0])
        problems = self.defect(lambda _document, service: service.update(network_mode="host"))
        self.assertIn("network_mode", problems[0])

    def test_data_outside_a_declared_named_volume_is_named(self) -> None:
        for volumes in ([], ["/srv/data:/var/lib/postgresql"], ["undeclared:/var/lib/postgresql"]):
            with self.subTest(volumes=volumes):
                problems = self.defect(lambda _document, service, volumes=volumes: service.update(volumes=volumes))
                self.assertEqual(1, len(problems))
                self.assertIn("named volumes", problems[0])

    def test_a_password_value_in_the_environment_is_named_and_a_file_reference_is_not(self) -> None:
        problems = self.defect(lambda _document, service: service["environment"].update({"POSTGRES_PASSWORD": "x", "PLANTED_TOKEN": "y"}))
        self.assertEqual([CREDENTIAL_REASON], problems)
        self.assertEqual([], self.defect(lambda _document, service: service["environment"].update({"OTHER_PASSWORD_FILE": "/run/secrets/x"})))

    def test_a_password_setting_that_a_staged_settings_file_gives_the_service_is_named_and_never_by_its_value(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            compose_folder = ansible.parent / "compose"
            track(compose_folder / "planted.env", "PLANTED_PASSWORD=plantedsecretvalue\n")
            postgres = compose_folder / "services" / "postgres.yml"
            track(postgres, postgres.read_text().replace("  postgres:\n", "  postgres:\n    env_file: [../planted.env]\n", 1))
            problems = service_problems("postgres", service_document("postgres"))
            name = "test_every_service_file_holds_the_designed_properties"
            with self.assertRaises(AssertionError):
                getattr(ServiceFilesTest(name), name)()
        self.assertEqual([CREDENTIAL_REASON], problems)

    def test_a_password_setting_whose_name_compose_interpolates_from_a_staged_settings_file_is_named_and_never_by_its_value(self) -> None:
        """The setting's name is a variable that the included file's folder sets (``compose/services/.env``): only Compose's full model of the project
        holds the name that the service gets."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            folder = ansible.parent / "compose" / "services"
            loki = folder / "loki.yml"
            original = loki.read_text()
            self.assertNotIn("    environment:", original)
            track(loki, original.replace("  loki:\n", '  loki:\n    environment:\n      - "${PLANTED_NAME:-PLANTED_DEBUG}=plantedsecretvalue"\n', 1))
            loki.write_text(original)
            track(folder / ".env", "PLANTED_NAME=PLANTED_PASSWORD\n")
            problems = service_problems("loki", service_document("loki"))
            name = "test_every_service_file_holds_the_designed_properties"
            with self.assertRaises(AssertionError) as failed:
                getattr(ServiceFilesTest(name), name)()
        self.assertEqual([CREDENTIAL_REASON.replace("postgres", "loki")], problems)
        shown = "".join(traceback.format_exception(failed.exception))
        self.assertIn(CREDENTIAL_REASON.replace("postgres", "loki"), shown)
        self.assertNotIn("plantedsecretvalue", shown)
        self.assertNotIn("PLANTED_PASSWORD", shown, "the failure shows the name that the staged settings file sets")

    def test_a_licence_value_in_the_environment_is_named_in_both_spellings_and_a_file_reference_is_not(self) -> None:
        for key in ("MINIO_LICENSE", "AISTOR_LICENCE", "SOME_LICENSE_TEXT"):
            with self.subTest(key=key):
                problems = self.defect(lambda _document, service, key=key: service["environment"].update({key: "x"}))
                self.assertEqual([CREDENTIAL_REASON], problems)
        self.assertEqual([], self.defect(lambda _document, service: service["environment"].update({"MINIO_LICENSE_FILE": "/run/secrets/x"})))

    def test_a_secret_that_the_file_does_not_declare_is_named(self) -> None:
        problems = self.defect(lambda document, _service: document.pop("secrets"))
        self.assertEqual(1, len(problems))
        self.assertIn("not declared", problems[0])
        problems = self.defect(lambda _document, service: service["secrets"].append("plantedsecretvalue"))
        self.assertEqual(["postgres (compose/services/postgres.yml): a secret that the service mounts is not declared in the file"], problems)

    def test_a_service_named_differently_from_its_file_is_named(self) -> None:
        document = self.good()
        document["services"]["other"] = document["services"].pop("postgres")
        self.assertIn("exactly one service", service_problems("postgres", document)[0])


if __name__ == "__main__":
    unittest.main()

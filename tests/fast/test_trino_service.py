"""The Trino service holds what only it can get wrong: a read-only server on the loopback address whose catalogs are tracked files.

The generic checks of ``test_compose_services`` hold every service to the shared rules. These checks hold Trino: its every environment value is defined,
because a missing value stops Trino at start, its catalogs are the native Nessie catalog with no credential and its access control refuses every write.
"""

from __future__ import annotations

import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import yaml

from tests.fast.git_fixture import ScanRefusal
from tests.fast.snapshot_gate import items, merged
from tests.fast.test_compose_services import service_document
from tests.fast.test_vm_target_switches import scratch_ansible, snapshot, track
from tests.fast.tool_answers import compose_model, staged_limits

CREDENTIAL_PROPERTY = re.compile(r"password|secret|token|access-key|credentials", re.IGNORECASE)
# Each file that Compose gives Trino, by its place in the container, and its tracked file in ``compose/trino``.
TRINO_FILES = {
    "/etc/trino/config.properties": "config.properties",
    "/etc/trino/node.properties": "node.properties",
    "/etc/trino/jvm.config": "jvm.config",
    "/etc/trino/access-control.properties": "access-control.properties",
    "/etc/trino/catalog/lake.properties": "lake.properties",
    "/etc/trino/catalog/lake_pinned.properties": "lake_pinned.properties",
}
# The two configs whose file a setting chooses, each by the one text that the check takes: a stack over a warehouse in a folder names the catalog without
# the S3 properties (FILE_CATALOGS), and every other stack mounts the default, the tracked file that the check opens.
CHOSEN_FILES = {
    "trino_lake": "${TRINO_LAKE_PROPERTIES:-../trino/lake.properties}",
    "trino_lake_pinned": "${TRINO_LAKE_PINNED_PROPERTIES:-../trino/lake_pinned.properties}",
}
FILE_CATALOGS = ("file_lake.properties", "file_lake_pinned.properties")
LAKE_LINE = f"file: {CHOSEN_FILES['trino_lake']}\n"


def service(name: str) -> dict[str, Any]:
    """The service ``name`` as Compose loads it from the staged snapshot (``service_document``)."""
    return dict(service_document(name)["services"][name])


def trino_files() -> dict[str, Path]:
    """Each file that Compose gives Trino, by its place in the container: the configs of Compose's effective model of the snapshot, each file in the
    snapshot (the boundary gate refuses any other place before Compose runs) and named by a plain path, because these checks open it: a file whose
    declaration that Compose uses (``config_declaration``) or written model names a variable (any ``$``, escaped too; ``CHOSEN_FILES`` holds the two
    exact texts that pass) is refused by that declaration
    before it is opened, because Compose's written model of a nested include under an explicit project folder does not keep a braced or escaped
    variable."""
    tree = snapshot()
    model, written = compose_model(tree), compose_model(tree, interpolate=False)
    found: dict[str, Path] = {}
    for entry in model["services"]["trino"].get("configs") or []:
        path = Path(str(model["configs"][entry["source"]]["file"]))
        if str(entry["target"]).startswith("/etc/trino/"):
            _, declared = config_declaration(str(entry["source"]))
            text = str(declared.value) if isinstance(declared, yaml.ScalarNode) else "$"
            chosen = text == CHOSEN_FILES.get(str(entry["source"]))
            if not chosen and ("$" in text or "$" in str(written["configs"][entry["source"]]["file"])):
                raise ScanRefusal(f"{config_place(str(entry['source']))}: a Trino file named by a variable, which the check does not read")
            if not path.resolve().is_relative_to(tree.resolve()):
                raise ScanRefusal(f"{config_place(str(entry['source']))}: a Trino file outside the snapshot, which the check does not read")
            found[str(entry["target"])] = path
    return found


def config_place(source: str) -> str:
    """``file:line`` of the ``file`` of the config ``source`` that Compose's model uses (``config_declaration``); line 0 of the root file when no
    file declares it."""
    relative, node = config_declaration(source)
    return f"{relative}:{node.start_mark.line + 1 if node is not None else 0}"


def config_declaration(
    source: str, relative: str = "compose/compose.yml", chain: tuple[str, ...] = (), base: str | None = None
) -> tuple[str, yaml.Node | None]:
    """The file and the ``file`` node of the config ``source`` that Compose's model uses, as the strict reader reads it: in the root file of the model
    (``compose/compose.yml``), whose own declaration wins over an included one, or, when that file does not declare it, in the first file that it
    includes (Compose's ``include``) that does, the same way down, where the files of one include's list of paths count from the last, because Compose
    loads them as override files and the later declaration is the one it uses; the root file and None when none does. As Compose resolves them, an
    include's paths are read from the folder ``base`` of the including file (its own folder for the root file), and an included file's own paths from
    the include's ``project_directory``, else from the folder of the include's first file. The chain is followed to its end at any depth, as Compose
    follows it; an include of a file already in the chain (``chain``), which Compose refuses as a cycle, is refused by the include's line."""
    tree = snapshot()
    folder = Path(relative).parent if base is None else Path(base)
    document = merged(yaml.compose((tree / relative).read_text(), Loader=yaml.CSafeLoader))
    node = merged(merged(document.get("configs")).get(source)).get("file")
    if node is not None:
        return relative, node
    for entry in items(document.get("include")):
        fields = merged(entry) if isinstance(entry, yaml.MappingNode) else {}
        listed = [path for path in items(fields.get("path") if fields else entry) if isinstance(path, yaml.ScalarNode)]
        project = fields.get("project_directory")
        inner = folder / str(project.value) if isinstance(project, yaml.ScalarNode) else (folder / str(listed[0].value)).parent if listed else folder
        for path in reversed(listed):
            included = Path(os.path.normpath(folder / str(path.value)))
            if (tree / included).resolve().is_relative_to(tree.resolve()) and (tree / included).is_file():
                name = str((tree / included).resolve().relative_to(tree.resolve()))
                if name in (*chain, relative):
                    raise ScanRefusal(f"{relative}:{path.start_mark.line + 1}: a Compose include of a file that includes it, which Compose refuses")
                if (found := config_declaration(source, name, (*chain, relative), os.path.normpath(inner)))[1] is not None:
                    return found
    return relative, None


def trino_file(target: str) -> Path:
    return trino_files()[f"/etc/trino/{target}"]


def properties(path: Path) -> dict[str, str]:
    pairs = (line.partition("=") for line in path.read_text().splitlines() if line.strip() and not line.startswith("#"))
    return {key.strip(): value.strip() for key, _, value in pairs}


class TrinoServiceTest(unittest.TestCase):
    def test_trino_is_a_supporting_service_with_its_limit_in_the_limits_file(self) -> None:
        entry = staged_limits(snapshot()).services["trino"]
        self.assertEqual(("compose", "supporting"), (entry.runtime, entry.group))

    def test_only_the_web_interface_is_published_and_only_on_the_loopback_address_where_caddy_routes_it(self) -> None:
        self.assertEqual(["127.0.0.1:${TRINO_HOST_PORT:-8080}:8080"], service("trino")["ports"])

    def test_trino_takes_the_forwarded_headers_that_caddy_adds_to_each_request(self) -> None:
        """Trino answers 406 to every request with such a header unless this property is true (Trino 484, docs/security/tls: a load balancer in front)."""
        self.assertIn("reverse_proxy 127.0.0.1:8080\n", (snapshot() / "compose" / "caddy" / "Caddyfile").read_text())
        self.assertEqual("true", properties(trino_file("config.properties")).get("http-server.process-forwarded"))

    def test_trino_runs_as_the_numeric_user_of_its_image_with_every_capability_dropped(self) -> None:
        trino = service("trino")
        self.assertEqual("1000:1000", trino["user"])
        self.assertEqual(["ALL"], trino["cap_drop"])
        self.assertEqual(["no-new-privileges:true"], trino["security_opt"])

    def test_the_heap_is_a_share_of_the_container_limit_and_no_size_is_typed(self) -> None:
        options = trino_file("jvm.config").read_text().splitlines()
        self.assertEqual([], [option for option in options if re.match(r"-X(mx|ms)", option)])
        share = [int(option.split("=")[1]) for option in options if option.startswith("-XX:MaxRAMPercentage=")]
        self.assertEqual(1, len(share))
        self.assertLessEqual(share[0], 70, "the rest of the container's limit is for the JVM's non-heap memory")
        self.assertNotIn("-XX:InitialRAMPercentage=80", options)

    def test_trino_is_read_only_so_no_query_writes_and_it_hides_the_sample_catalogs(self) -> None:
        self.assertEqual({"access-control.name": "read-only"}, properties(trino_file("access-control.properties")))
        server = properties(trino_file("config.properties"))
        self.assertEqual("static", server["catalog.management"])
        self.assertEqual({"jmx", "memory", "tpcds", "tpch"}, set(server["catalog.disabled-catalogs"].split(",")))
        self.assertFalse([key for key in server if CREDENTIAL_PROPERTY.search(key)])

    def test_every_catalog_is_the_native_nessie_catalog_and_holds_no_credential(self) -> None:
        catalogs = {target.removeprefix("/etc/trino/catalog/"): path for target, path in trino_files().items() if target.startswith("/etc/trino/catalog/")}
        self.assertEqual(["lake.properties", "lake_pinned.properties"], sorted(catalogs))
        mounted = {path.resolve() for path in trino_files().values()}
        folder = snapshot() / "compose" / "trino"
        unmounted = sorted(path.name for path in folder.iterdir() if path.resolve() not in mounted)
        self.assertEqual(sorted(FILE_CATALOGS), unmounted, "a file in Trino's folder that no config mounts, so no check reads it")
        for name, path in sorted(catalogs.items()):
            with self.subTest(catalog=name):
                catalog = properties(path)
                self.assertEqual("iceberg", catalog["connector.name"])
                self.assertEqual("nessie", catalog["iceberg.catalog.type"])
                self.assertEqual("${ENV:NESSIE_URI}", catalog["iceberg.nessie-catalog.uri"])
                self.assertEqual("${ENV:WAREHOUSE_LOCATION}", catalog["iceberg.nessie-catalog.default-warehouse-dir"])
                self.assertEqual("${ENV:TRINO_FS_S3_ENABLED}", catalog["fs.s3.enabled"])
                self.assertEqual("${ENV:TRINO_FS_HADOOP_ENABLED}", catalog["fs.hadoop.enabled"])
                self.assertFalse([key for key in catalog if CREDENTIAL_PROPERTY.search(key)])

    def test_a_catalog_of_a_file_warehouse_holds_no_property_of_the_s3_file_system_so_trino_starts_with_it(self) -> None:
        """Trino refuses a property that its enabled file systems do not use, so the catalogs for a warehouse in a folder carry the Nessie properties and the
        Hadoop file system and none of the ``s3.`` ones. They are the S3 catalogs less the S3 file system, so the two kinds cannot drift apart."""
        folder = snapshot() / "compose" / "trino"
        for s3_name, file_name in zip(("lake.properties", "lake_pinned.properties"), FILE_CATALOGS, strict=True):
            with self.subTest(catalog=file_name):
                s3, file = properties(folder / s3_name), properties(folder / file_name)
                self.assertEqual([], [key for key in file if key.startswith("s3.")])
                self.assertEqual("false", file["fs.s3.enabled"])
                self.assertEqual("true", file["fs.hadoop.enabled"])
                shared = {key: value for key, value in s3.items() if not key.startswith(("s3.", "fs."))}
                self.assertEqual(shared, {key: value for key, value in file.items() if not key.startswith("fs.")})

    def test_the_s3_catalogs_are_the_ones_that_hold_the_s3_properties_and_are_the_default(self) -> None:
        for name in ("lake.properties", "lake_pinned.properties"):
            with self.subTest(catalog=name):
                self.assertEqual(
                    {"s3.endpoint", "s3.region", "s3.path-style-access"},
                    {key for key in properties(snapshot() / "compose" / "trino" / name) if key.startswith("s3.")},
                )
        for source, text in CHOSEN_FILES.items():
            with self.subTest(config=source):
                _, declared = config_declaration(source)
                self.assertEqual(text, declared.value if declared is not None else None)

    def test_the_main_catalog_follows_main_and_the_pinned_catalog_follows_the_setting(self) -> None:
        self.assertEqual("main", properties(trino_file("catalog/lake.properties"))["iceberg.nessie-catalog.ref"])
        self.assertEqual("${ENV:TRINO_PINNED_REF}", properties(trino_file("catalog/lake_pinned.properties"))["iceberg.nessie-catalog.ref"])

    def test_every_environment_value_that_a_catalog_reads_is_set_by_the_service_so_trino_starts(self) -> None:
        wanted = {name for path in trino_files().values() if path.suffix == ".properties" for name in re.findall(r"\$\{ENV:(\w+)\}", path.read_text())}
        defined = set(service("trino")["environment"])
        self.assertEqual([], sorted(wanted - defined))

    def test_the_file_system_defaults_are_the_host_s3_and_the_pinned_reference_defaults_to_main(self) -> None:
        environment = service("trino")["environment"]
        self.assertEqual("${TRINO_FS_S3_ENABLED:-true}", environment["TRINO_FS_S3_ENABLED"])
        self.assertEqual("${TRINO_FS_HADOOP_ENABLED:-false}", environment["TRINO_FS_HADOOP_ENABLED"])
        self.assertEqual("${TRINO_PINNED_REF:-main}", environment["TRINO_PINNED_REF"])

    def test_an_unset_warehouse_location_is_an_s3_placeholder_that_fails_when_read_and_never_a_local_folder(self) -> None:
        self.assertEqual("${WAREHOUSE_LOCATION:-s3://warehouse-location-not-set/warehouse/}", service("trino")["environment"]["WAREHOUSE_LOCATION"])

    def test_trino_reads_its_own_short_lived_access_read_only_and_never_the_host_role(self) -> None:
        environment = service("trino")["environment"]
        self.assertEqual("true", environment["AWS_EC2_METADATA_DISABLED"])
        self.assertEqual("/etc/workload_access/client_config", environment["AWS_CONFIG_FILE"])
        self.assertIn("workload_access_trino:/run/workload_access:ro", service("trino")["volumes"])

    def test_the_healthcheck_asks_trino_itself_and_waits_for_a_healthy_nessie(self) -> None:
        trino = service("trino")
        self.assertIn("/usr/lib/trino/bin/health-check", " ".join(trino["healthcheck"]["test"]))
        self.assertEqual({"nessie": {"condition": "service_healthy", "required": True}}, trino["depends_on"])


class StagedReadTest(unittest.TestCase):
    """The Trino checks read the staged snapshot through Compose and the staged limits, so a staged defect fails them when the work tree's copy is right."""

    def test_a_staged_writable_access_control_or_a_staged_limit_group_fails_its_check_when_the_work_tree_copy_is_right(self) -> None:
        files = {path.name: path.read_text() for path in (snapshot() / "compose" / "trino").iterdir()}
        for relative, old, new, name in (
            (
                "compose/trino/access-control.properties",
                "read-only",
                "allow-all",
                "test_trino_is_read_only_so_no_query_writes_and_it_hides_the_sample_catalogs",
            ),
            (
                "compose/limits.yml",
                "  trino:\n    runtime: compose\n    group: supporting\n",
                "  trino:\n    runtime: compose\n    group: batch_bronze\n",
                "test_trino_is_a_supporting_service_with_its_limit_in_the_limits_file",
            ),
        ):
            with self.subTest(file=relative), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                for file, text in files.items():
                    track(ansible.parent / "compose" / "trino" / file, text)
                path = ansible.parent / relative
                original = path.read_text()
                self.assertIn(old, original)
                track(path, original.replace(old, new, 1))
                path.write_text(original)
                with self.assertRaises(AssertionError):
                    getattr(TrinoServiceTest(name), name)()

    def test_a_staged_catalog_file_that_compose_does_not_mount_fails_the_catalog_check(self) -> None:
        """A catalog file in Trino's folder that no config mounts is a catalog that the check never reads: the folder's files and the mounted set agree."""
        name = "test_every_catalog_is_the_native_nessie_catalog_and_holds_no_credential"
        real = {path.name: path.read_text() for path in sorted((snapshot() / "compose" / "trino").iterdir())}
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            for file, text in {**real, "lake_planted.properties": "connector.name=planted\n"}.items():
                track(ansible.parent / "compose" / "trino" / file, text)
            with self.assertRaises(AssertionError):
                getattr(TrinoServiceTest(name), name)()


class TrinoFilesTest(unittest.TestCase):
    """Trino's files are opened by these checks, so each is the tracked file of its place, named by a plain path."""

    def test_each_file_that_trino_reads_is_the_tracked_file_of_its_place(self) -> None:
        folder = snapshot() / "compose" / "trino"
        self.assertEqual({target: folder / name for target, name in TRINO_FILES.items()}, trino_files())

    def test_a_staged_catalog_from_another_tracked_file_fails_and_a_catalog_named_by_a_variable_is_refused(self) -> None:
        name = "test_each_file_that_trino_reads_is_the_tracked_file_of_its_place"
        tracked = {file: (snapshot() / "compose" / "trino" / file).read_text() for file in TRINO_FILES.values()}
        for case, written in (("another tracked file", "../../docs/planted_lake.properties"), ("a variable", "${PLANTED_LAKE:-../trino/lake.properties}")):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                trino = ansible.parent / "compose" / "services" / "trino.yml"
                original = trino.read_text()
                self.assertIn(LAKE_LINE, original)
                for file, text in tracked.items():
                    track(ansible.parent / "compose" / "trino" / file, text)
                track(ansible.parent / "docs" / "planted_lake.properties", tracked["lake.properties"])
                track(trino, original.replace(LAKE_LINE, f"file: {written}\n", 1))
                trino.write_text(original)
                if case == "a variable":
                    with self.assertRaises(ScanRefusal) as refused:
                        trino_files()
                    line = original[: original.index(LAKE_LINE)].count("\n") + 1
                    self.assertEqual(
                        f"compose/services/trino.yml:{line}: a Trino file named by a variable, which the check does not read", str(refused.exception)
                    )
                else:
                    with self.assertRaises(AssertionError):
                        getattr(TrinoFilesTest(name), name)()

    def test_a_trino_file_named_by_a_variable_in_an_included_file_is_refused_by_the_included_file_and_its_line(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            trino = ansible.parent / "compose" / "services" / "trino.yml"
            original = trino.read_text()
            prefix, configs = original.split("\nconfigs:\n", maxsplit=1)
            self.assertIn(LAKE_LINE, configs)
            included = "configs:\n" + configs.replace(LAKE_LINE, "file: ${PLANTED_LAKE:-../trino/lake.properties}\n", 1)
            track(trino, "include: [planted_configs.compose]\n" + prefix + "\n")
            track(trino.parent / "planted_configs.compose", included)
            trino.write_text(original)
            with self.assertRaises(ScanRefusal) as refused:
                trino_files()
        line = included[: included.index("file: ${PLANTED_LAKE")].count("\n") + 1
        self.assertEqual(
            f"compose/services/planted_configs.compose:{line}: a Trino file named by a variable, which the check does not read", str(refused.exception)
        )

    def test_a_trino_file_that_the_later_file_of_an_include_list_declares_is_refused_by_that_file_and_its_line(self) -> None:
        """An include whose path is a list loads its files as Compose's override files, so the later file's declaration is the one that Compose uses."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            trino = ansible.parent / "compose" / "services" / "trino.yml"
            original = trino.read_text()
            prefix, configs = original.split("\nconfigs:\n", maxsplit=1)
            plain = "configs:\n" + configs
            later = "configs:\n  trino_lake:\n    file: ${PLANTED_LAKE:-../trino/lake.properties}\n"
            track(trino, "include:\n  - path: [planted_first.compose, planted_later.compose]\n" + prefix + "\n")
            track(trino.parent / "planted_first.compose", plain)
            track(trino.parent / "planted_later.compose", later)
            trino.write_text(original)
            with self.assertRaises(ScanRefusal) as refused:
                trino_files()
        self.assertEqual("compose/services/planted_later.compose:3: a Trino file named by a variable, which the check does not read", str(refused.exception))

    def test_a_trino_file_declared_at_the_end_of_a_long_include_chain_is_read_as_compose_reads_it(self) -> None:
        """The reviewer's form: Trino's service file includes a chain of nine files and the last declares the configs; Compose
        follows the chain to its end, so the check reads the tracked files that Compose mounts, at any depth (before the fix it stopped at eight and
        refused the plain path as a variable)."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            trino = ansible.parent / "compose" / "services" / "trino.yml"
            prefix, configs = trino.read_text().split("\nconfigs:\n", maxsplit=1)
            track(trino, f"include: [planted-0.compose]\n{prefix}\n")
            for number in range(8):
                track(trino.with_name(f"planted-{number}.compose"), f"include: [planted-{number + 1}.compose]\n")
            last = f"configs:\n{configs}"
            track(trino.with_name("planted-8.compose"), last)
            self.assertTrue(str(compose_model(snapshot())["configs"]["trino_lake"]["file"]).endswith("/compose/trino/lake.properties"))
            folder = snapshot() / "compose" / "trino"
            self.assertEqual({target: folder / name for target, name in TRINO_FILES.items()}, trino_files())
            line = last[: last.index(LAKE_LINE)].count("\n") + 1
            self.assertEqual(f"compose/services/planted-8.compose:{line}", config_place("trino_lake"))

    def test_a_trino_file_named_by_a_variable_under_an_explicit_project_folder_is_refused_by_the_included_declaration(self) -> None:
        """The reviewer's forms: Trino's service file includes a file with an explicit project folder, which includes the file that declares the
        configs; Compose's written model of that nested include holds the braced variable's default, not the variable, and an escaped dollar as a
        plain one, so on the code before the fix the check read the file that the default names. Each declaration that a variable names, braced,
        plain or escaped, is refused by the included file and its line."""
        for form, declaration in (("braced", "${PLANTED_LAKE:-PATH}"), ("plain", "$PLANTED_LAKE"), ("escaped", "$${PLANTED_LAKE:-PATH}")):
            with self.subTest(form=form), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                trino = ansible.parent / "compose" / "services" / "trino.yml"
                original = trino.read_text()
                prefix, configs = original.split("\nconfigs:\n", maxsplit=1)
                deep = configs.replace("../trino/", "../../../trino/")
                deep_line = LAKE_LINE.replace("../trino/", "../../../trino/")
                self.assertIn(deep_line, deep)
                written = declaration.replace("PATH", "../../../trino/lake.properties")
                leaf = "configs:\n" + deep.replace(deep_line, f"file: {written}\n", 1)
                track(trino, "include:\n  - path: planted_base.compose\n    project_directory: planted/deep\n" + prefix + "\n")
                track(trino.parent / "planted_base.compose", "include: [planted_leaf.compose]\n")
                track(trino.parent / "planted" / "deep" / "planted_leaf.compose", leaf)
                if form == "plain":
                    track(trino.parent / "planted" / "deep" / ".env", "PLANTED_LAKE=../../../trino/lake.properties\n")
                trino.write_text(original)
                with self.assertRaises(ScanRefusal) as refused:
                    trino_files()
                line = leaf[: leaf.index("file: $")].count("\n") + 1
                self.assertEqual(
                    f"compose/services/planted/deep/planted_leaf.compose:{line}: a Trino file named by a variable, which the check does not read",
                    str(refused.exception),
                )

    def test_a_config_of_a_nested_include_under_a_project_folder_is_cited_in_the_file_that_compose_loads(self) -> None:
        """The reviewer's form: the root file includes a file with a project folder, and that file includes ``leaf.compose``, which Compose reads from
        the project folder (its project folder's ``leaf.compose``), not from the including file's own folder; the citation names the file that Compose
        loads."""
        with tempfile.TemporaryDirectory() as scratch:
            tree = Path(scratch)
            files = {
                "compose/compose.yml": "include:\n  - path: fragments/base.compose\n    project_directory: project\n",
                "compose/fragments/base.compose": "include: [leaf.compose]\n",
                "compose/fragments/leaf.compose": "configs:\n  test:\n    file: fragments.properties\n",
                "compose/project/leaf.compose": "services: {}\nconfigs:\n  test:\n    file: project.properties\n",
            }
            for relative, text in files.items():
                (tree / relative).parent.mkdir(parents=True, exist_ok=True)
                (tree / relative).write_text(text)
            with mock.patch.object(sys.modules[__name__], "snapshot", return_value=tree):
                self.assertEqual("compose/project/leaf.compose:4", config_place("test"))

    def test_a_trino_file_that_the_root_file_declares_is_refused_by_the_root_file_and_its_line_which_compose_uses(self) -> None:
        """The reviewer's form: the root file of the model declares Trino's configs and the service file none, so the declaration that Compose's
        model uses is the root file's, and the refusal names it."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            compose = ansible.parent / "compose"
            root, trino = compose / "compose.yml", compose / "services" / "trino.yml"
            original = trino.read_text()
            prefix, configs = original.split("\nconfigs:\n", maxsplit=1)
            moved = configs.replace("../trino/", "./trino/").replace("${TRINO_LAKE_PROPERTIES:-", "${PLANTED_LAKE:-", 1)
            staged = root.read_text() + "\nconfigs:\n" + moved
            track(trino, prefix + "\n")
            track(root, staged)
            trino.write_text(original)
            with self.assertRaises(ScanRefusal) as refused:
                trino_files()
        line = staged[: staged.index("file: ${PLANTED_LAKE")].count("\n") + 1
        self.assertEqual(f"compose/compose.yml:{line}: a Trino file named by a variable, which the check does not read", str(refused.exception))


if __name__ == "__main__":
    unittest.main()

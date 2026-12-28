"""Every image that a host mode starts, in Docker and in k3s, is one that the deploy put on the host, named in the source and pinned by its digest.

A runner starts each of its containers with ``--pull never``, and the deploy pulls only the images that its Compose files name, so a host mode that names any
other image cannot start on a fresh host. A pod starts from k3s's own image store, which holds none of Docker's images: there the deploy puts the image of
the helper pod that makes the volume of Airbyte's object store (``k3s_helper_image``). The runners stay untracked, so each check skips when they are not on
this machine.

The scan reads each runner's source: from the entry of its host mode it follows every name that the code reads (a function, a method by its name, a constant),
so it can take in more code than a host run reaches and never less, but for a name that is built from text. Each image reference on that path (a name with a
version number in its tag), and each service whose image a helper reads (``compose_image`` and ``load_image``), must be the deploy's.

Limit: the scan does not follow the words of a launch to its image, so it does not see an image without a version number in its tag (``busybox``,
``busybox:latest``) or one that is chosen at run time. ``--pull never`` refuses such a start on a fresh host, and the host run shows it.
"""

from __future__ import annotations

import ast
import functools
import re
import unittest
from collections.abc import Iterator
from typing import Any

from scripts.images import pins
from scripts.project_config import ROOT
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import ROLES, group_variables
from tests.fast.runner_import import ABSENT, E2E, import_runner, present

# The entry of each runner's host mode. A runner whose command line has no local mode is read whole (``None``).
HOST_ENTRIES: dict[str, str | None] = {
    "ingestion_host": None,
    "stack_airbyte": None,
    "stack_caddy": "run_host",
    "stack_dagster": "run_host",
    "stack_groups": "run_host",
    "stack_jobs_records": "run_host",
    "stack_kafka": "run_host",
    "stack_monitoring": "run_host",
    "stack_nessie": "run_host",
    "stack_openbao": "run_host",
    "stack_postgres": "run_host",
}
IMAGE = re.compile(r"(?:[a-z0-9.-]+(?::[0-9]+)?/)*[a-z0-9][a-z0-9._-]*:[A-Za-z0-9_][A-Za-z0-9_.-]*[0-9][A-Za-z0-9_.-]*(?:@sha256:[0-9a-f]{64})?")
IMAGE_SETTING = re.compile(r"\$\{(IMAGE_[A-Z0-9_]+):\?[^}]*\}")
IMAGE_HELPERS = frozenset({"compose_image", "load_image"})
# The image of the volume provisioner's helper pod in the manifest of each k3s release (manifests/local-storage.yaml), with its index digest on Docker Hub.
K3S_HELPER_IMAGES = {
    "v1.37.2+k3s1": "rancher/mirrored-library-busybox:1.37.0@sha256:101b4afd76732482eff9b95cae5f94bcf295e521fbec4e01b69c5421f3f3f3e5",
}
# An IPv4 address with a port and the start of an IPv6 address have the form of an image with a tag.
ADDRESS = re.compile(r"[0-9.]+:[0-9]+|[0-9a-f]{1,4}:[0-9a-f]{1,4}")


@functools.cache
def deployed_services() -> dict[str, str]:
    """Each service whose image the deploy pulls before the runs, with that image: every service of the Compose files but the storage services', which only the
    AIStor step pulls and only with a licence (``pull_images.yml``)."""
    built = {pins.variable_name(name): str(item["digest"]) for name, item in load_pins().items()}
    found: dict[str, str] = {}
    for entry in mapping(ROOT / "compose" / "compose.yml")["include"]:
        for name, service in mapping(ROOT / "compose" / entry)["services"].items():
            setting = IMAGE_SETTING.fullmatch(str(service["image"]))
            found[name] = built[setting[1]] if setting else str(service["image"])
    return {name: image for name, image in found.items() if name not in group_variables()["compose_stack_storage_services"]}


@functools.cache
def k3s_helper_image() -> str | None:
    """The one image that a pod of a live check may start from."""
    image = group_variables().get("k3s_helper_image")
    return image if isinstance(image, str) else None


def mapping(path: Any) -> dict[str, Any]:
    document = load_yaml(path.read_text())
    if not isinstance(document, dict):
        raise ValueError(f"{path.name} is not a mapping")
    return document


def load_pins() -> dict[str, dict[str, str]]:
    found: dict[str, dict[str, str]] = mapping(ROOT / "compose" / "image_pins.yml")["images"]
    return found


class Definitions:
    """What the names of a module stand for: a plain name for a function, a class (its ``__init__``) or a constant of the module, and an attribute for a method
    or a setting of any of its classes."""

    def __init__(self, tree: ast.Module) -> None:
        self.plain: dict[str, list[ast.AST]] = {}
        self.attributes: dict[str, list[ast.AST]] = {}
        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                for item in node.body:
                    self.add(self.attributes, item)
                self.plain[node.name] = list(self.attributes.get("__init__", []))
            else:
                self.add(self.plain, node)

    @staticmethod
    def add(names: dict[str, list[ast.AST]], node: ast.stmt) -> None:
        if isinstance(node, ast.FunctionDef):
            names.setdefault(node.name, []).append(node)
        targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign) else []
        for target in targets:
            if isinstance(target, ast.Name):
                names.setdefault(target.id, []).append(node)

    def read_by(self, node: ast.AST) -> list[ast.AST]:
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            return self.plain.get(node.id, [])
        return self.attributes.get(node.attr, []) if isinstance(node, ast.Attribute) else []


def reached(tree: ast.Module, entry: str | None) -> Iterator[ast.AST]:
    """Every node on the path from ``entry``, or of the whole module."""
    if entry is None:
        yield from ast.walk(tree)
        return
    known = Definitions(tree)
    pending = list(known.plain[entry])
    seen: set[int] = set()
    while pending:
        definition = pending.pop()
        if id(definition) in seen:
            continue
        seen.add(id(definition))
        for node in ast.walk(definition):
            yield node
            pending.extend(known.read_by(node))


def foreign_images(source: str, entry: str | None) -> set[str]:
    """What the host mode of ``source`` starts and the deploy does not put on the host: an image, or the service whose image a helper reads."""
    services = deployed_services()
    images = set(services.values())
    tree = ast.parse(source)
    found: set[str] = set()
    for node in reached(tree, entry):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if IMAGE.fullmatch(node.value) and not ADDRESS.fullmatch(node.value) and node.value not in images:
                found.add(node.value)
        elif isinstance(node, ast.Call) and (node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")) in IMAGE_HELPERS:
            named = [word.value for word in node.args if isinstance(word, ast.Constant)]
            found.update(str(name) for name in named if name not in services)
    return found


class HostImages(unittest.TestCase):
    def test_the_deploy_pulls_each_image_by_its_digest(self) -> None:
        services = deployed_services()
        self.assertIn("postgres", services)
        self.assertNotIn("aistor", services)
        for name, image in services.items():
            with self.subTest(service=name):
                self.assertRegex(image, r"@sha256:[0-9a-f]{64}$")

    def test_the_scan_finds_a_foreign_image_on_the_path_of_the_host_mode_only(self) -> None:
        source = (
            'PROBE = "alpine:3.20"\nclass Stack:\n    def case(self): return self.start(PROBE)\n    def start(self, image): return image\n'
            'def run_host(stack): stack.case()\ndef run_local(stack): stack.start("busybox:1.36")\n'
        )
        self.assertEqual({"alpine:3.20"}, foreign_images(source, "run_host"))
        self.assertEqual({"busybox:1.36"}, foreign_images(source, "run_local"))
        self.assertEqual({"alpine:3.20", "busybox:1.36"}, foreign_images(source, None))
        self.assertEqual({"aistor"}, foreign_images('def run_host(): return compose_image("aistor"), compose_image("postgres")', "run_host"))
        self.assertEqual(set(), foreign_images('def run_host(): return "127.0.0.1:9090"', "run_host"))

    def test_the_image_of_the_pods_is_the_one_that_the_pinned_k3s_starts_for_the_volume_of_airbyte(self) -> None:
        variables = group_variables()
        self.assertEqual(K3S_HELPER_IMAGES[variables["k3s_version"]], variables["k3s_helper_image"])
        values = mapping(ROLES / "airbyte" / "files" / "values.yaml")
        self.assertTrue(values["minio"]["enabled"] and values["minio"]["storage"]["volumeClaimValue"])
        self.assertNotIn("local-storage", (ROLES / "k3s" / "tasks" / "main.yml").read_text(), "the provisioner makes the volume")

    def test_every_runner_with_a_live_mode_is_read(self) -> None:
        live = {path.stem for path in E2E.glob("*.py") if "host_target" in path.read_text()}
        self.assertLessEqual(live, set(HOST_ENTRIES))

    def test_every_image_that_a_host_mode_starts_is_one_that_the_deploy_pulled(self) -> None:
        if not all(present(name) for name in HOST_ENTRIES):
            self.skipTest(ABSENT)
        for name, entry in HOST_ENTRIES.items():
            with self.subTest(runner=name):
                self.assertEqual(set(), foreign_images((E2E / f"{name}.py").read_text(), entry))

    def test_the_monitoring_runs_probe_starts_from_the_deployed_postgresql_image_and_makes_no_volume(self) -> None:
        module = import_runner("stack_monitoring")
        words = module.probe_words("echo done", "one", options=["-v", "volume:/loki"])
        self.assertEqual(["-v", "volume:/loki"], words[:2])
        image = words.index(deployed_services()["postgres"])
        self.assertEqual(["-c", "echo done", "one"], words[image + 1 :])
        options = words[:image]
        self.assertEqual("sh", options[options.index("--entrypoint") + 1])
        # The image declares its data folder as a volume: a tmpfs mount covers it, so the engine makes no volume without a name.
        self.assertEqual("/var/lib/postgresql", options[options.index("--tmpfs") + 1])


if __name__ == "__main__":
    unittest.main()

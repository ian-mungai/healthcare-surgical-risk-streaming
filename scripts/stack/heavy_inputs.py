"""The three numbers that Terraform needs from the limits file to calculate the heavy-job figure.

The limits loader is the one reader of ``compose/limits.yml``, so the file is validated once and Terraform reads no YAML of its own. ``main`` prints one JSON
object with exactly these positive whole numbers, in MiB: ``host_reserve_mib``, ``always_on_limits_mib`` (the sum of the limits of the services of the
always-on groups, as ``scripts/stack/groups.py`` defines them, which includes the streaming job's service) and ``spark_limit_mib`` (the largest limit of the
batch Spark job services, because one batch job runs at a time, which the Spark slot of ``scripts/stack/spark_slot.py`` enforces). The Terraform wrapper stages
the object as ``heavy_inputs.tfvars.json`` in each run's copy of the configuration.

``.venv/bin/python -m scripts.stack.heavy_inputs`` prints the JSON.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Sequence

from scripts.held_output import advise, show_error
from scripts.operator_output import operator_command
from scripts.stack.groups import ALWAYS_ON_GROUPS
from scripts.stack.job_workloads import SPARK_SERVICES
from scripts.stack.limits import LIMITS_FILE, FixedLimitsError, Limits, LimitsError, load_limits


def heavy_inputs_document(limits: Limits) -> dict[str, int]:
    """The three numbers from checked limits, or ``LimitsError`` naming what the file lacks."""
    always_on = [entry.memory_limit_mib for entry in limits.services.values() if entry.group in ALWAYS_ON_GROUPS]
    if not always_on:
        raise FixedLimitsError(f"the limits file holds no service of the always-on groups ({', '.join(sorted(ALWAYS_ON_GROUPS))})")
    missing = [name for name in SPARK_SERVICES if name not in limits.services]
    if missing:
        raise FixedLimitsError(f"the limits file holds no service {', '.join(missing)}, whose limit is a Spark job's")
    return {
        "host_reserve_mib": limits.host_reserve_mib,
        "always_on_limits_mib": sum(always_on),
        "spark_limit_mib": max(limits.services[name].memory_limit_mib for name in SPARK_SERVICES),
    }


def heavy_inputs_text(limits: Limits) -> str:
    return json.dumps(heavy_inputs_document(limits), indent=2, sort_keys=True) + "\n"


@operator_command
def main(argv: Sequence[str] | None = None) -> int:
    if list(sys.argv[1:] if argv is None else argv):
        advise("usage: python -m scripts.stack.heavy_inputs\n")
        return 2
    try:
        text = heavy_inputs_text(load_limits(LIMITS_FILE))
    except LimitsError as error:
        return show_error(error)
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())

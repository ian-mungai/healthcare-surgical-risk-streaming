"""The Docker check proves the effective log rotation: the driver that runs and the settings in the file.

The role registers the running driver and the content of ``/etc/docker/daemon.json``. The check runs here through the real
``ansible-playbook`` with the values a host would give, so these cases cover a stale file and a wrong setting. That Docker runs
with the file is the work of the step before it, whose cases are in ``tests/slow/test_unit_starts.py``.
"""

from __future__ import annotations

import base64
import json
import unittest

from tests.slow.ansible_support import run_task_file

GOOD_CONFIGURATION = {"log-driver": "json-file", "log-opts": {"max-size": "50m", "max-file": "5"}}
MESSAGE = "Docker's log rotation is not in effect"


def verdict(configuration: object = None, *, driver: str = "json-file", size: str = "50m", files: str = "5") -> tuple[int, str]:
    content = json.dumps(GOOD_CONFIGURATION if configuration is None else configuration)
    result = run_task_file(
        "docker",
        "verify_log_rotation.yml",
        {
            "docker_log_max_size": size,
            "docker_log_max_file": files,
            "docker_logging_driver": {"stdout": driver},
            "docker_daemon_configuration": {"content": base64.b64encode(content.encode()).decode()},
        },
    )
    return result.returncode, result.stdout + result.stderr


class LogRotationTest(unittest.TestCase):
    def test_the_expected_file_and_driver_pass(self) -> None:
        code, output = verdict()
        self.assertEqual(0, code, output)

    def test_a_different_size_limit_in_the_file_is_refused(self) -> None:
        code, output = verdict(GOOD_CONFIGURATION | {"log-opts": {"max-size": "500m", "max-file": "5"}})
        self.assertNotEqual(0, code)
        self.assertIn(MESSAGE, output)

    def test_a_different_file_count_in_the_file_is_refused(self) -> None:
        code, output = verdict(GOOD_CONFIGURATION | {"log-opts": {"max-size": "50m", "max-file": "50"}})
        self.assertNotEqual(0, code)
        self.assertIn(MESSAGE, output)

    def test_a_file_without_rotation_settings_is_refused(self) -> None:
        code, output = verdict({"log-driver": "json-file"})
        self.assertNotEqual(0, code)
        self.assertIn(MESSAGE, output)

    def test_a_running_driver_other_than_json_file_is_refused(self) -> None:
        code, output = verdict(driver="local")
        self.assertNotEqual(0, code)
        self.assertIn(MESSAGE, output)

    def test_the_pinned_settings_decide_not_fixed_values(self) -> None:
        code, output = verdict(GOOD_CONFIGURATION | {"log-opts": {"max-size": "10m", "max-file": "3"}}, size="10m", files="3")
        self.assertEqual(0, code, output)
        code, output = verdict(size="10m", files="3")
        self.assertNotEqual(0, code)
        self.assertIn(MESSAGE, output)


if __name__ == "__main__":
    unittest.main()

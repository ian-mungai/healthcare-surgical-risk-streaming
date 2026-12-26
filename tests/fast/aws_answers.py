"""``Aws.answer`` for a stand-in that overrides ``Aws.call`` alone, so one list of replies serves both reads of the AWS module.

A reply of None stands for the service's own absence code here. ``tests/fast/test_absence_proof.py`` drives the real module, where a null reply is no absence.
"""

from __future__ import annotations

from typing import Any

from scripts.aws_cli import Answer


def answer_of(reply: Any) -> Answer:
    return Answer(absent=reply is None, reply=reply)

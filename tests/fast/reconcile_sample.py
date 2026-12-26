"""The numbered inputs of the reconciliation run (``tests/e2e/silver_reconcile.py``): the case numbers of its sample and the numbers of its plants. They are
kept out of the runner, so that neither its record nor the copy of its script that the record folder holds names a case, also not the one that the run moves
to a test-set patient.

The sample's cases are development cases of the published release. ``HELD_CASE`` is the one that the run moves to a synthetic patient of the test set, so
that the held-out checks have rows to read. ``NUMERIC_CASE`` is the one whose reading is planted twice and ``FAULT_CASE`` the one that the planted faults
change. ``APPENDED_CASE`` and ``OTHER_PATIENT`` are synthetic numbers that a plant appends.
"""

from __future__ import annotations

CASES = (908, 1147, 2466, 5754)
HELD_CASE = 2466
NUMERIC_CASE = 908
FAULT_CASE = 1147
APPENDED_CASE = "9999991"
OTHER_PATIENT = "999999991"

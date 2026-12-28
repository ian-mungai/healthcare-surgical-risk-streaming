# Hand-built boundary cases

This folder is the only place for a case that a person builds by hand to reach one edge that no published recording reaches, for example a reading on a threshold or a gap of one second.

- A case here is never mixed with published data. It is never listed in `tests/fixtures/vitaldb/` and never counted as a candidate for the fixed sample.
- Each file is named for the edge it reaches, and the test that uses it says why a published recording cannot reach that edge.
- The project keeps published and invented data apart: small fixed samples for tests come from the published recordings, which `tests/fixtures/vitaldb/` pins by key and checksum.

## Files

- `held_out_event_case.json`: the number of the synthetic case of a test-set patient that the pressure series run (`tests/e2e/silver_hypotension.py`) plants beside a synthetic development case, so that its check can show that no event is built for a patient outside the development sets. No published recording can be this case, because the test set stays sealed. The number is in this file alone: no record, attached source or command line may hold it (`tests/fast/test_runner_heldout_numbers.py`).
- `hypotension_plant_waveform.json`: the planted arterial seconds that the pressure series run gives to each of its two synthetic cases, with the boundary of the event rule that each low run reaches. No published recording can be placed on each of these boundaries. The synthetic held-out case gets the same seconds, so its size follows from them: they are in this file alone, the run reads them only when it writes the plant, and no attached source may hold them (`tests/fast/test_runner_heldout_numbers.py`).
- `replay_cases.json`: two tiny cases for the fast tests of the event model and of the replay loop (`tests/fast/test_replay_*.py`). The rule is written in the file. The acceptance test of the replay (`tests/e2e/stack_replay.py`) uses the published recordings only.

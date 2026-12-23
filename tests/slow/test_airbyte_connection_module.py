"""The step that makes the raw connection in a running Airbyte: it creates what is missing and never changes what is there.

A fake of Airbyte's public API stands in for the server. It keeps the objects and their jobs, adds fields of its own to every answer and keeps a log of each
write, so these cases show what a real server shows: a first run creates the source, the destination and the connection once; a later run on the objects as
the deploy made them sends no write; an object that differs in any field, an object of the earlier release, a destination that writes to AWS, a job that has
not ended and a reply that is not whole each stop the run before any write with a fixed notice that names the kind of object and no ID or value; and no run
ever sends a PUT, a PATCH, a DELETE or a cancellation. Real calls over HTTP run in the acceptance test and in the host's live batch.
"""

from __future__ import annotations

import base64
import contextlib
import copy
import http.client
import io
import json
import re
import socket
import socketserver
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from unittest import mock

from tests.fast.airbyte_stand_in import (
    CREATED,
    DESTINATION_DEFINITION_ID,
    EARLIER,
    HIDDEN_ONE,
    HIDDEN_THREE,
    HIDDEN_TWO,
    KEY_ID,
    KEY_VALUE,
    KEYS,
    MASK,
    MASKED_FIELDS,
    MISSING,
    MODULE,
    MODULE_UNDER_TEST,
    NOTICE,
    PUBLIC_KEY,
    REPLY_SCHEMA,
    SOURCE_DEFINITION_ID,
    WORKSPACE,
    FakeAirbyte,
    apply,
    auth_secret,
    document,
    made,
    served,
    token_reply,
    workspace_row,
)
from tests.slow.ansible_support import ROLES


class StopsTest(unittest.TestCase):
    """The helpers of the cases that stop: the run raises the module's error with the fixed notice and has sent no write."""

    def stopped(self, api: FakeAirbyte, wanted: dict[str, Any] | None = None, *, at_create: bool = False) -> str:
        """``at_create``: the run stops at a create it made, so the creates before it and that one were sent; the caller checks them."""
        before = list(api.writes)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            apply(api, wanted)
        if at_create:
            self.assertEqual([], api.edits())
        else:
            self.assertEqual(before, api.writes, "the run stops before any write")
        message = str(raised.exception)
        self.assertIn(NOTICE, message)
        for value in (KEY_ID, KEY_VALUE, WORKSPACE, *api.objects["sources"], *api.objects["destinations"], *api.objects["connections"], "http://"):
            self.assertNotIn(value, message, "the notice names the kind of object and no ID, value or path")
        self.assertIsNone(re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-", message))
        return message


class CreateAndRepeatTest(StopsTest):
    def test_on_an_airbyte_with_the_built_in_definitions_each_object_is_created_once_and_no_definition_is_written(self) -> None:
        api = FakeAirbyte()
        changes = apply(api)
        self.assertEqual(CREATED, changes)
        self.assertEqual(["POST /sources", "POST /destinations", "POST /connections"], api.writes)
        connected = api.only("connections")
        self.assertEqual((api.only("sources")["sourceId"], api.only("destinations")["destinationId"]), (connected["sourceId"], connected["destinationId"]))
        self.assertEqual(SOURCE_DEFINITION_ID, api.only("sources")["definitionId"], "the source takes the built-in definition's id")
        self.assertEqual(DESTINATION_DEFINITION_ID, api.only("destinations")["definitionId"])
        self.assertEqual((1, 1), (len(api.objects["source_definitions"]), len(api.objects["destination_definitions"])), "no definition was added")

    def test_a_rerun_on_the_objects_as_the_deploy_made_them_sends_no_write_although_the_platform_adds_fields_of_its_own(self) -> None:
        api = made()
        for run in (2, 3):
            with self.subTest(run=run):
                self.assertEqual([], apply(api))
                self.assertEqual([], api.writes)
                self.assertEqual([], [call for call in api.calls if not call.startswith("GET ")])

    def test_a_rerun_with_jobs_that_have_ended_sends_no_write(self) -> None:
        api = made()
        for status in ("succeeded", "failed", "cancelled"):
            api.add_job(api.only("connections")["connectionId"], status)
        self.assertEqual([], apply(api))
        self.assertEqual([], api.writes)
        self.assertTrue(any(re.fullmatch(r"GET /jobs/\d+", call) for call in api.calls), "each listed job is read by its own ID")

    def test_many_objects_in_pages_are_all_seen(self) -> None:
        api = made()
        for index in range(230):
            api.objects["sources"][f"{index:08d}-4444-4444-4444-444444444444"] = {
                "sourceId": f"{index:08d}-4444-4444-4444-444444444444",
                "sourceType": "file",
                "createdAt": 1,
                "name": f"other_{index}",
                "definitionId": "44444444-4444-4444-4444-444444444444",
                "workspaceId": WORKSPACE,
                "configuration": {},
            }
        self.assertEqual([], apply(api))
        self.assertEqual([], api.writes)

    def test_a_missing_member_is_created_beside_the_ones_that_match_and_joined_to_them(self) -> None:
        api = made()
        api.objects["connections"].clear()
        self.assertEqual(["connection"], apply(api))
        self.assertEqual(["POST /connections"], api.writes)
        connected = api.only("connections")
        self.assertEqual((api.only("sources")["sourceId"], api.only("destinations")["destinationId"]), (connected["sourceId"], connected["destinationId"]))

    def test_a_retry_after_a_first_run_that_failed_at_a_create_creates_only_what_is_missing_and_edits_nothing(self) -> None:
        for failing, kept in (("POST /destinations", ["source"]), ("POST /connections", ["source", "destination"])):
            with self.subTest(failing=failing):
                api = FakeAirbyte()
                api.fail_on = failing
                self.stopped(api, at_create=True)
                api.fail_on = None
                self.assertEqual([kind for kind in CREATED if kind not in kept], apply(api))
                self.assertEqual([], api.edits())
                self.assertEqual([], apply(api))
                self.assertEqual([], api.edits())


DOCUMENT_FIELD_CHANGES: dict[str, Callable[[FakeAirbyte], None]] = {
    "the source's name": lambda api: api.only("sources").__setitem__("name", "vitaldb_release_source_old"),
    "the source's definition": lambda api: api.only("sources").__setitem__("definitionId", "66666666-6666-6666-6666-666666666666"),
    "a selected file of the source": lambda api: api.only("sources")["configuration"]["streams"][0]["globs"].pop(),
    "the source's delivery": lambda api: api.only("sources")["configuration"]["delivery_method"].__setitem__("delivery_type", "use_records_transfer"),
    "the source's endpoint": lambda api: api.only("sources")["configuration"].__setitem__("endpoint", ""),
    "the source's credential kind": lambda api: api.only("sources")["configuration"]["credentials"].__setitem__("auth_type", "default_credentials"),
    "a role field on the source": lambda api: api.only("sources")["configuration"].__setitem__("role_arn", "a role"),
    "a key field missing from the source": lambda api: api.only("sources")["configuration"]["credentials"].pop("aws_access_key_id"),
    "the destination's definition": lambda api: api.only("destinations").__setitem__("definitionId", "66666666-6666-6666-6666-666666666666"),
    "the destination's bucket": lambda api: api.only("destinations")["configuration"].__setitem__("s3_bucket_name", "another-bucket"),
    "the destination's prefix": lambda api: api.only("destinations")["configuration"].__setitem__("s3_bucket_path", "elsewhere"),
    "the destination's endpoint port": lambda api: api.only("destinations")["configuration"].__setitem__("s3_endpoint", "http://10.42.0.1:9001"),
    "the destination's format": lambda api: api.only("destinations")["configuration"].__setitem__("format", {"format_type": "CSV"}),
    "an old key field on the destination": lambda api: api.only("destinations")["configuration"].__setitem__("aws_access_key_id", "x"),
    "a key field missing from the destination": lambda api: api.only("destinations")["configuration"].pop("secret_access_key"),
    "the connection's status": lambda api: api.only("connections").__setitem__("status", "inactive"),
    "the connection's schedule": lambda api: api.only("connections").__setitem__("schedule", {"scheduleType": "cron", "cronExpression": "0 0 * * * ?"}),
    "the connection's namespace": lambda api: api.only("connections").__setitem__("namespaceDefinition", "source"),
    "a stream of the connection": lambda api: api.only("connections")["configurations"]["streams"][0].__setitem__("syncMode", "full_refresh_overwrite"),
    "the connection's source": lambda api: api.only("connections").__setitem__("sourceId", "66666666-6666-6666-6666-666666666666"),
    "the connection's destination": lambda api: api.only("connections").__setitem__("destinationId", "66666666-6666-6666-6666-666666666666"),
}


class ExistingObjectTest(StopsTest):
    """An object of the raw connection's names passes only when a read of its own ID shows it exactly as the deploy makes it; any one difference stops."""

    def test_each_single_field_difference_stops_the_run_before_any_write(self) -> None:
        for label, change in DOCUMENT_FIELD_CHANGES.items():
            with self.subTest(label):
                api = made()
                change(api)
                self.stopped(api)

    def test_a_difference_that_only_a_read_of_the_id_shows_stops_too(self) -> None:
        api = made()
        real = api.read

        def behind(parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            answer = real(parts, offset, query)
            if parts == ["destinations", api.only("destinations")["destinationId"]]:
                answer["configuration"]["s3_bucket_path"] = "elsewhere"
            return answer

        with mock.patch.object(api, "read", behind):
            self.stopped(api)

    def test_a_destination_of_the_name_of_another_type_stops_before_a_connection_is_written(self) -> None:
        """Sol round 15, High 2: the raw connection's destination must be of the pinned S3 type, whatever its configuration shows."""
        api = made()
        api.objects["connections"].clear()
        api.only("destinations")["destinationType"] = "postgres"
        self.stopped(api)

    def test_the_recount_reads_every_listed_destination_by_id_and_stops_on_a_difference(self) -> None:
        """Sol round 15, High 2: a destination that the list first leaves out, and then shows with an AIStor endpoint that a read of its ID does not
        hold, stops the run at the recount: the read shows a destination that writes to AWS."""
        api = FakeAirbyte()
        other = api.new_id()
        configuration = copy.deepcopy(document()["destination"]["configuration"])
        configuration.pop("s3_endpoint")
        api.objects["destinations"][other] = {
            "destinationId": other,
            "workspaceId": WORKSPACE,
            "definitionId": DESTINATION_DEFINITION_ID,
            "destinationType": "s3",
            "name": "synthetic-other-destination",
            "configuration": configuration,
        }
        real = api.listing

        def late(kind: str, offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            answer = real(kind, offset, query)
            if kind == "destinations" and not api.writes:
                return {"data": [], "next": ""}
            for row in answer["data"] if kind == "destinations" else []:
                if row["destinationId"] == other:
                    row["configuration"]["s3_endpoint"] = "http://192.0.2.10:9000"
            return answer

        with mock.patch.object(api, "listing", late):
            self.stopped(api, at_create=True)
        self.assertIn(f"GET /destinations/{other}", api.calls)

    def test_a_newly_listed_destination_whose_row_differs_from_its_read_in_any_field_stops_the_recount(self) -> None:
        """From the round 15 plants: the read and the list row must be the same record even when neither shows a problem of its own, so a list row whose
        name differs from the read of its ID stops the run."""
        for changed in (False, True):
            with self.subTest(changed=changed):
                api = FakeAirbyte()
                other = api.new_id()
                api.objects["destinations"][other] = {
                    "destinationId": other,
                    "workspaceId": WORKSPACE,
                    "definitionId": DESTINATION_DEFINITION_ID,
                    "destinationType": "s3",
                    "name": "synthetic-other-destination",
                    "configuration": copy.deepcopy(document()["destination"]["configuration"]),
                }
                real = api.listing

                def late(
                    kind: str, offset: int, query: dict[str, list[str]], api: FakeAirbyte = api, other: str = other, changed: bool = changed, real: Any = real
                ) -> Any:
                    answer = real(kind, offset, query)
                    if kind == "destinations" and not api.writes:
                        return {"data": [], "next": ""}
                    for row in answer["data"] if kind == "destinations" and changed else []:
                        if row["destinationId"] == other:
                            row["name"] = "synthetic-renamed-destination"
                    return answer

                with mock.patch.object(api, "listing", late):
                    if changed:
                        self.stopped(api, at_create=True)
                    else:
                        apply(api, document())
                self.assertIn(f"GET /destinations/{other}", api.calls)

    def test_a_connection_of_the_name_whose_source_or_destination_is_missing_stops(self) -> None:
        for kind in ("sources", "destinations"):
            with self.subTest(kind=kind):
                api = made()
                api.objects[kind].clear()
                self.stopped(api)

    def test_another_connection_that_joins_the_raw_connection_s_source_or_destination_stops(self) -> None:
        for end in ("sourceId", "destinationId"):
            with self.subTest(end=end):
                api = made()
                other = copy.deepcopy(api.only("connections")) | {"connectionId": "55555555-5555-5555-5555-555555555555", "name": "someone_else"}
                other["sourceId" if end == "destinationId" else "destinationId"] = "66666666-6666-6666-6666-666666666666"
                api.objects["connections"][other["connectionId"]] = other
                self.stopped(api)

    def test_two_objects_of_one_of_the_names_stop(self) -> None:
        for kind, key in (("sources", "sourceId"), ("destinations", "destinationId"), ("connections", "connectionId")):
            with self.subTest(kind=kind):
                api = made()
                twin = copy.deepcopy(api.only(kind)) | {key: "77777777-7777-7777-7777-777777777777"}
                api.objects[kind][twin[key]] = twin
                self.stopped(api)

    def test_a_job_of_the_connection_that_has_not_ended_stops(self) -> None:
        for status in ("pending", "running", "incomplete", "a status of a later release"):
            with self.subTest(status=status):
                api = made()
                api.add_job(api.only("connections")["connectionId"], "succeeded")
                api.add_job(api.only("connections")["connectionId"], status)
                self.stopped(api)

    def test_a_job_that_a_list_calls_ended_and_a_read_of_its_id_shows_running_stops(self) -> None:
        api = made()
        api.job_reads[api.add_job(api.only("connections")["connectionId"], "succeeded")] = "running"
        self.stopped(api)

    def test_a_list_of_the_connection_s_jobs_that_holds_a_job_of_another_connection_stops(self) -> None:
        api = made()
        number = api.add_job(api.only("connections")["connectionId"], "succeeded")
        real = api.read

        def other(parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            answer = real(parts, offset, query)
            if parts == ["jobs", str(number)]:
                answer["connectionId"] = "66666666-6666-6666-6666-666666666666"
            return answer

        with mock.patch.object(api, "read", other):
            self.stopped(api)

    def test_each_object_of_the_earlier_record_load_stops_a_first_run_and_a_rerun(self) -> None:
        for kind, names in EARLIER.items():
            for name in names:
                for scenario in ("first", "rerun"):
                    with self.subTest(kind=kind, name=name, scenario=scenario):
                        api = FakeAirbyte() if scenario == "first" else made()
                        key = {"sources": "sourceId", "destinations": "destinationId", "connections": "connectionId"}[kind]
                        row: dict[str, Any] = {key: "44444444-4444-4444-4444-444444444444", "name": name, "workspaceId": WORKSPACE}
                        row |= {"definitionId": "44444444-4444-4444-4444-444444444445", "configuration": {}} if kind != "connections" else {}
                        if kind == "connections":
                            row |= {"sourceId": "44444444-4444-4444-4444-444444444446", "destinationId": "44444444-4444-4444-4444-444444444447"}
                            row |= {"status": "inactive", "schedule": {"scheduleType": "manual"}, "configurations": {"streams": []}}
                        api.objects[kind][row[key]] = row
                        self.assertIn("earlier", self.stopped(api))

    def test_a_destination_that_writes_to_aws_stops_whatever_its_name(self) -> None:
        for name in ("vitaldb_release_destination", "someone_else"):
            for endpoint in (None, "", "https://s3.us-west-2.amazonaws.com"):
                with self.subTest(name=name, endpoint=endpoint):
                    api = FakeAirbyte()
                    configuration = copy.deepcopy(document()["destination"]["configuration"])
                    configuration.pop("s3_endpoint")
                    if endpoint is not None:
                        configuration["s3_endpoint"] = endpoint
                    identifier = "44444444-4444-4444-4444-444444444444"
                    row = {
                        "destinationId": identifier,
                        "name": name,
                        "workspaceId": WORKSPACE,
                        "definitionId": DESTINATION_DEFINITION_ID,
                        "configuration": configuration,
                    }
                    api.objects["destinations"][identifier] = row
                    self.assertIn("AWS", self.stopped(api))

    def test_a_destination_of_another_name_at_aistor_does_not_stop_the_run(self) -> None:
        api = FakeAirbyte()
        configuration = copy.deepcopy(document()["destination"]["configuration"])
        identifier = "44444444-4444-4444-4444-444444444444"
        api.objects["destinations"][identifier] = {
            "destinationId": identifier,
            "name": "someone_else",
            "workspaceId": WORKSPACE,
            "definitionId": DESTINATION_DEFINITION_ID,
            "destinationType": "s3",
            "configuration": configuration,
        }
        self.assertEqual(CREATED, apply(api))


class EarlierDestinationTest(StopsTest):
    """An S3 destination whose configuration is empty or partial cannot show where it writes, so the check and the run stop with no write. Failure mode: a
    destination with no bucket name reads as one that does not write to AWS."""

    def destination(self, api: FakeAirbyte, configuration: dict[str, Any], **fields: Any) -> None:
        identifier = api.new_id()
        api.objects["destinations"][identifier] = {
            "destinationId": identifier,
            "workspaceId": WORKSPACE,
            "definitionId": DESTINATION_DEFINITION_ID,
            "name": "ordinary-older-target",
            "configuration": configuration,
        } | fields

    def test_an_s3_destination_with_an_empty_or_partial_configuration_stops_the_check_and_the_run(self) -> None:
        for label, configuration, fields in (
            ("an empty configuration of a destination of type s3", {}, {"destinationType": "s3"}),
            ("an endpoint and no bucket", {"s3_endpoint": "http://192.0.2.7:9000"}, {}),
            ("an empty bucket name", {"s3_bucket_name": "", "s3_endpoint": "http://192.0.2.7:9000"}, {}),
            ("a bucket name that is not text", {"s3_bucket_name": 7}, {"destinationType": "s3"}),
            ("an endpoint that is not text", {"s3_bucket_name": "synthetic-bucket", "s3_endpoint": 7}, {}),
            ("an empty type", copy.deepcopy(document()["destination"]["configuration"]), {"destinationType": ""}),
            (
                "a bucket and an endpoint and no path, region or format",
                {"s3_bucket_name": "synthetic-bucket", "s3_endpoint": "http://192.0.2.7:9000"},
                {"destinationType": "s3"},
            ),
            *(
                (
                    f"an S3 configuration without {field}",
                    {name: value for name, value in document()["destination"]["configuration"].items() if name != field},
                    {"destinationType": "s3"},
                )
                for field in ("s3_bucket_path", "s3_bucket_region", "format")
            ),
            ("an empty bucket path", document()["destination"]["configuration"] | {"s3_bucket_path": ""}, {"destinationType": "s3"}),
            ("a format that is not an object", document()["destination"]["configuration"] | {"format": "JSONL"}, {"destinationType": "s3"}),
        ):
            for run in ("check", "apply"):
                with self.subTest(f"{label}: {run}"):
                    api = FakeAirbyte() if run == "check" else made()
                    self.destination(api, configuration, **cast(dict[str, Any], fields))
                    with self.assertRaises(MODULE_UNDER_TEST.Stopped) as raised:
                        MODULE_UNDER_TEST.check_earlier(api) if run == "check" else apply(api)
                    self.assertIn("empty or partial", str(raised.exception))
                    self.assertEqual([], api.writes)

    def test_a_destination_with_no_type_or_a_type_that_is_not_text_is_not_a_whole_reply(self) -> None:
        for label, value in (("no type", MISSING), ("a type that is not text", 7)):
            for run in ("check", "apply"):
                with self.subTest(f"{label}: {run}"):
                    api = FakeAirbyte() if run == "check" else made()
                    self.destination(api, copy.deepcopy(document()["destination"]["configuration"]), destinationType=value)
                    with self.assertRaises(MODULE_UNDER_TEST.Stopped) as raised:
                        MODULE_UNDER_TEST.check_earlier(api) if run == "check" else apply(api)
                    self.assertIn("did not answer whole", str(raised.exception))
                    self.assertEqual([], api.writes)

    def test_control_a_destination_of_another_type_and_a_whole_one_at_aistor_pass(self) -> None:
        for configuration, fields in (
            ({"host": "synthetic-host"}, {"destinationType": "postgres"}),
            (copy.deepcopy(document()["destination"]["configuration"]), {"destinationType": "s3"}),
        ):
            with self.subTest(fields=fields):
                api = FakeAirbyte()
                self.destination(api, configuration, **fields)
                self.assertEqual([], MODULE_UNDER_TEST.check_earlier(api))

    def test_a_project_destination_with_empty_credential_fields_stops_before_the_connection_is_created(self) -> None:
        for field in ("access_key_id", "secret_access_key"):
            with self.subTest(field=field):
                api = made()
                api.objects["connections"].clear()
                real = api.masked

                def unmasked(node: Any, field: str = field, real: Any = real) -> Any:
                    found = real(node)
                    configuration = found.get("configuration") if isinstance(found, dict) else None
                    if isinstance(configuration, dict) and field in configuration:
                        configuration[field] = ""
                    return found

                with mock.patch.object(api, "masked", unmasked):
                    self.stopped(api)
                self.assertEqual([], api.writes)


class CredentialValueTest(StopsTest):
    """An existing project destination whose credential field holds anything but Airbyte's mask or the expected key stops before any create: an empty
    string, one of whitespace only, or another key read in plain text. Failure mode: a read that shows a key as text passes because it is text."""

    def holding(self, value: str) -> tuple[FakeAirbyte, Any]:
        api = made()
        api.objects["connections"].clear()
        real = api.masked

        def unmasked(node: Any, real: Any = real) -> Any:
            found = real(node)
            configuration = found.get("configuration") if isinstance(found, dict) else None
            if isinstance(configuration, dict) and "access_key_id" in configuration:
                configuration["access_key_id"] = value
            return found

        return api, unmasked

    def test_another_key_in_plain_text_or_whitespace_stops_before_the_connection_is_created(self) -> None:
        for label, value in (("another key", "synthetic-different-key"), ("a space", " "), ("a tab and a new line", "\t\n"), ("the empty string", "")):
            with self.subTest(label):
                api, unmasked = self.holding(value)
                with mock.patch.object(api, "masked", unmasked):
                    self.stopped(api)
                self.assertEqual([], api.writes)

    def test_a_key_field_holds_the_mask_or_the_value_that_is_sent_and_no_other_field_may_be_there(self) -> None:
        keys = frozenset({"access_key_id", "secret_access_key"})
        sent: dict[str, Any] = {"access_key_id": "a", "secret_access_key": "k", "path": "landing"}
        for found in (sent, sent | {"access_key_id": MASK, "secret_access_key": MASK}):
            self.assertTrue(MODULE_UNDER_TEST.configured(found, sent, keys), "control")
        for label, found in (
            ("a blank", sent | {"access_key_id": ""}),
            ("a space", sent | {"access_key_id": " "}),
            ("another key", sent | {"access_key_id": "b"}),
            ("a null", sent | {"access_key_id": None}),
            ("a mask at a field that is no key", sent | {"path": MASK}),
            ("a field more", sent | {"role_arn": MASK}),
            ("a field less", {name: value for name, value in sent.items() if name != "path"}),
        ):
            with self.subTest(label):
                self.assertFalse(MODULE_UNDER_TEST.configured(found, sent, keys))

    def test_control_the_mask_or_the_expected_key_in_plain_text_creates_the_connection(self) -> None:
        for label, value in (("the mask", MASK), ("the expected key", KEYS["access_key_id"])):
            with self.subTest(label):
                api, unmasked = self.holding(value)
                with mock.patch.object(api, "masked", unmasked):
                    self.assertEqual(["connection"], apply(api))


class NotWholeTest(StopsTest):
    """A list or a read whose reply is not whole, or that fails, counts as "something may exist": the run stops with the notice and writes nothing."""

    def test_each_read_of_a_rerun_that_is_not_whole_stops(self) -> None:
        api = made()
        api.add_job(api.only("connections")["connectionId"], "succeeded")
        apply(api)
        reads = sorted({call.split("?")[0] for call in api.calls})
        self.assertGreaterEqual(len(reads), 8)
        for read in reads:
            with self.subTest(read=read):
                fresh = made()
                fresh.add_job(fresh.only("connections")["connectionId"], "succeeded")
                fresh.fail_on = read
                self.stopped(fresh)

    def test_each_read_of_a_first_run_that_is_not_whole_stops(self) -> None:
        api = FakeAirbyte()
        apply(api)
        for read in sorted({call.split("?")[0] for call in api.calls if call.startswith("GET ") and not re.search(r"/[0-9a-f]{8}-", call)}):
            with self.subTest(read=read):
                fresh = FakeAirbyte()
                fresh.fail_on = read
                # A first run lists the new connection's jobs only after its creates, in the recount.
                self.stopped(fresh, at_create=read == "GET /jobs")

    def test_an_object_that_a_list_shows_and_a_read_of_its_id_does_not_find_stops(self) -> None:
        api = made()
        real = api.read

        def gone(parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            if parts == ["sources", api.only("sources")["sourceId"]]:
                raise MODULE_UNDER_TEST.NotFound("GET answered 404")
            return real(parts, offset, query)

        with mock.patch.object(api, "read", gone):
            self.stopped(api)


class CreateConfirmTest(StopsTest):
    """A create counts only when its whole reply names the new object and a read of that ID shows it as it was sent; otherwise the run stops at once."""

    def test_a_create_that_is_acknowledged_and_not_kept_stops_and_no_later_create_follows(self) -> None:
        for index, kind in enumerate(CREATED):
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                api.stale.add(("POST", kind))
                self.stopped(api, at_create=True)
                self.assertEqual([("POST", earlier) for earlier in CREATED[: index + 1]], api.write_log)

    def test_a_created_object_that_a_read_shows_otherwise_stops(self) -> None:
        for kind in CREATED:
            for field, value in (("name", "renamed by the server"), ("workspaceId", "55555555-5555-5555-5555-555555555555")):
                with self.subTest(kind=kind, field=field):
                    api = FakeAirbyte()
                    real = api.store

                    def altered(
                        method: str,
                        parts: list[str],
                        body: dict[str, Any],
                        kind: str = kind,
                        real: Any = real,
                        api: FakeAirbyte = api,
                        field: str = field,
                        value: str = value,
                    ) -> dict[str, Any]:
                        record: dict[str, Any] = real(method, parts, body)
                        if parts[0] == f"{kind}s":
                            api.objects[f"{kind}s"][record[f"{kind}Id"]][field] = value
                        return record

                    with mock.patch.object(api, "store", altered):
                        self.stopped(api, at_create=True)
                    self.assertEqual([("POST", earlier) for earlier in CREATED[: CREATED.index(kind) + 1]], api.write_log)

    def test_after_the_last_create_each_kind_is_listed_again_and_holds_one_object_of_its_project_name(self) -> None:
        api = FakeAirbyte()
        self.assertEqual(CREATED, apply(api))
        after = api.calls[api.calls.index("POST /connections") + 1 :]
        for kind in CREATED:
            self.assertTrue(any(call.startswith(f"GET /{kind}s?workspaceIds={WORKSPACE}&") for call in after), f"the {kind}s are listed after the creates")

    def test_a_second_object_of_a_project_name_that_the_list_after_the_creates_shows_stops_with_the_created_notice(self) -> None:
        """A list that looked whole and left out an object of the name (or a create that the server stored twice): the recount finds two of the name."""
        for kind in CREATED:
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                real = api.store

                def twice(method: str, parts: list[str], body: dict[str, Any], kind: str = kind, real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
                    record: dict[str, Any] = real(method, parts, body)
                    if parts[0] == f"{kind}s":
                        other = copy.deepcopy(api.objects[f"{kind}s"][record[f"{kind}Id"]])
                        other[f"{kind}Id"] = "77777777-7777-7777-7777-777777777777"
                        api.objects[f"{kind}s"][other[f"{kind}Id"]] = other
                    return record

                with mock.patch.object(api, "store", twice):
                    message = self.stopped(api, at_create=True)
                self.assertIn(f"may hold a {kind} that this run created", message)
                self.assertEqual([("POST", made) for made in CREATED], api.write_log)

    def test_a_row_of_the_list_after_the_creates_that_differs_from_the_confirmed_object_stops_with_the_created_notice(self) -> None:
        """The recount compares the whole listed record of each project object with the one that a read confirmed: same name and ID are not enough."""
        other = "55555555-5555-5555-5555-555555555555"

        def put(field_name: str, value: Any) -> Callable[[dict[str, Any]], None]:
            return lambda row: row.__setitem__(field_name, copy.deepcopy(value))

        def drop_field(row: dict[str, Any]) -> None:
            row["configuration"].pop(sorted(row["configuration"])[-1])

        def add_field(row: dict[str, Any]) -> None:
            row["configuration"]["a_field_the_read_did_not_show"] = "synthetic"

        def add_stream_field(row: dict[str, Any]) -> None:
            row["configurations"]["a_field_the_read_did_not_show"] = "synthetic"

        changes: list[tuple[str, str, Callable[[dict[str, Any]], None]]] = [
            ("source", "workspaceId", put("workspaceId", other)),
            ("source", "definitionId", put("definitionId", other)),
            ("source", "configuration", put("configuration", {"bucket": "synthetic-other-bucket"})),
            ("source", "a configuration field left out", drop_field),
            ("source", "a field the read did not show", add_field),
            ("destination", "workspaceId", put("workspaceId", other)),
            ("destination", "configuration", put("configuration", {"s3_bucket_name": "synthetic-other-bucket"})),
            ("destination", "a configuration field left out", drop_field),
            ("connection", "connectionId", put("connectionId", other)),
            ("connection", "workspaceId", put("workspaceId", other)),
            ("connection", "sourceId", put("sourceId", other)),
            ("connection", "destinationId", put("destinationId", other)),
            ("connection", "status", put("status", "inactive")),
            ("connection", "schedule", put("schedule", {"scheduleType": "cron"})),
            ("connection", "namespaceDefinition", put("namespaceDefinition", "source")),
            ("connection", "a field the read did not show", add_stream_field),
            ("source", "a top-level field only the list shows", put("synthetic_attribute", True)),
            ("source", "a top-level field only the read shows", lambda row: row.pop("sourceType")),
            ("source", "sourceType", put("sourceType", "synthetic-other-type")),
            ("source", "a number where the read holds a true", put("createdAt", True)),
            ("destination", "a nested text where the read holds a number", lambda row: row["configuration"].update(s3_bucket_region=1)),
            ("connection", "a top-level field only the read shows", lambda row: row.pop("tags")),
            ("connection", "a true where the read holds a number", put("createdAt", True)),
        ]
        for kind, field_name, change in changes:
            with self.subTest(kind=kind, field=field_name):
                api = FakeAirbyte()
                real = api.listing

                def altered(
                    name: str,
                    offset: int,
                    query: dict[str, list[str]],
                    kind: str = kind,
                    change: Callable[[dict[str, Any]], None] = change,
                    real: Any = real,
                    api: FakeAirbyte = api,
                ) -> dict[str, Any]:
                    reply: dict[str, Any] = real(name, offset, query)
                    if name == f"{kind}s" and len(api.writes) == len(CREATED):
                        for row in reply["data"]:
                            change(row)
                    return reply

                with mock.patch.object(api, "listing", altered):
                    message = self.stopped(api, at_create=True)
                self.assertIn(f"may hold a {kind} that this run created", message)
                self.assertEqual([("POST", made) for made in CREATED], api.write_log)

    def test_the_recount_stops_on_another_connection_that_joins_the_project_actors_although_the_first_list_left_it_out(self) -> None:
        """The whole list after the creates holds exactly one connection that joins the project's source or destination: the one that the run confirmed."""
        api = made()
        api.only("connections")["name"] = "another-copy"
        real = api.listing

        def stale(name: str, offset: int, query: dict[str, list[str]], real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
            reply: dict[str, Any] = real(name, offset, query)
            if name == "connections" and not api.writes:
                return {"data": [], "next": ""}
            return reply

        with mock.patch.object(api, "listing", stale):
            message = self.stopped(api, at_create=True)
        self.assertIn("may hold a connection that this run created", message)
        self.assertEqual([("POST", "connection")], api.write_log)

    def test_the_recount_stops_on_an_id_that_the_list_shows_under_two_names(self) -> None:
        for kind in CREATED:
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                real = api.listing

                def doubled(name: str, offset: int, query: dict[str, list[str]], kind: str = kind, real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
                    reply: dict[str, Any] = real(name, offset, query)
                    if name == f"{kind}s" and len(api.writes) == len(CREATED) and reply["data"]:
                        reply["data"].append(reply["data"][0] | {"name": "second-name-for-the-same-id"})
                    return reply

                with mock.patch.object(api, "listing", doubled):
                    message = self.stopped(api, at_create=True)
                self.assertIn(f"may hold a {kind} that this run created", message)

    def test_the_recount_stops_on_an_earlier_or_aws_destination_that_only_the_list_after_the_creates_shows(self) -> None:
        aws = copy.deepcopy(document()["destination"]["configuration"])
        aws.pop("s3_endpoint")
        for label, name, configuration in (
            ("a destination of the earlier record load", "vitaldb_records_destination", {"s3_bucket_name": "synthetic-older-bucket"}),
            ("a destination that writes to AWS", "synthetic-aws-destination", aws),
        ):
            with self.subTest(label):
                api = FakeAirbyte()
                identifier = api.new_id()
                api.objects["destinations"][identifier] = {
                    "destinationId": identifier,
                    "workspaceId": WORKSPACE,
                    "definitionId": DESTINATION_DEFINITION_ID,
                    "name": name,
                    "destinationType": "s3",
                    "configuration": configuration,
                }
                real = api.listing

                def hidden(kind: str, offset: int, query: dict[str, list[str]], real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
                    if kind == "destinations" and not api.writes:
                        return {"data": [], "next": ""}
                    reply: dict[str, Any] = real(kind, offset, query)
                    return reply

                with mock.patch.object(api, "listing", hidden):
                    message = self.stopped(api, at_create=True)
                self.assertIn("this run created", message)
                self.assertEqual([("POST", made) for made in CREATED], api.write_log)

    def test_the_recount_stops_on_a_job_of_the_new_connection_that_has_not_ended(self) -> None:
        for status in ("pending", "running", "incomplete"):
            with self.subTest(status=status):
                api = FakeAirbyte()
                real = api.write

                def started(
                    method: str, parts: list[str], body: dict[str, Any], real: Any = real, api: FakeAirbyte = api, status: str = status
                ) -> dict[str, Any]:
                    answer: dict[str, Any] = real(method, parts, body)
                    if (method, parts) == ("POST", ["connections"]):
                        api.add_job(str(answer["connectionId"]), status)
                    return answer

                with mock.patch.object(api, "write", started):
                    message = self.stopped(api, at_create=True)
                self.assertIn("may hold a connection that this run created", message)

    def test_control_a_job_of_the_new_connection_that_has_ended_passes_the_recount(self) -> None:
        api = FakeAirbyte()
        real = api.write

        def ended(method: str, parts: list[str], body: dict[str, Any], real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
            answer: dict[str, Any] = real(method, parts, body)
            if (method, parts) == ("POST", ["connections"]):
                api.add_job(str(answer["connectionId"]), "succeeded")
            return answer

        with mock.patch.object(api, "write", ended):
            self.assertEqual(CREATED, apply(api))

    def test_control_the_recount_passes_objects_of_other_names_that_join_nothing_of_the_project(self) -> None:
        api = FakeAirbyte()
        for kind, key in (("sources", "sourceId"), ("destinations", "destinationId")):
            identifier = api.new_id()
            configuration = copy.deepcopy(document()[kind[:-1]]["configuration"])
            api.objects[kind][identifier] = {
                key: identifier,
                "name": f"someone-else-{kind}",
                "workspaceId": WORKSPACE,
                "definitionId": DESTINATION_DEFINITION_ID if kind == "destinations" else SOURCE_DEFINITION_ID,
                f"{kind[:-1]}Type": "s3",
                "configuration": configuration,
            }
        self.assertEqual(CREATED, apply(api))

    def test_a_list_after_the_creates_that_is_not_whole_stops_with_the_created_notice(self) -> None:
        for kind in CREATED:
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                real = api.listing

                def cut(name: str, offset: int, query: dict[str, list[str]], kind: str = kind, real: Any = real, api: FakeAirbyte = api) -> dict[str, Any]:
                    reply: dict[str, Any] = real(name, offset, query)
                    if name == f"{kind}s" and len(api.writes) == len(CREATED):
                        reply.pop("next")
                    return reply

                with mock.patch.object(api, "listing", cut):
                    message = self.stopped(api, at_create=True)
                self.assertIn(f"may hold a {kind} that this run created", message)

    def test_a_faulty_answer_of_each_create_stops_at_that_create(self) -> None:
        for index, kind in enumerate(CREATED):
            for how in ("missing", "empty", "not a uuid"):
                with self.subTest(kind=kind, how=how):
                    api = FakeAirbyte()
                    api.write_damage = ("POST", kind, f"{kind}Id", how)
                    self.stopped(api, at_create=True)
                    self.assertEqual([("POST", earlier) for earlier in CREATED[: index + 1]], api.write_log)

    def test_a_create_whose_reply_is_not_whole_stops_and_names_no_value(self) -> None:
        for kind in CREATED:
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                api.fail_on = f"POST /{kind}s"
                self.assertIn(kind, self.stopped(api, at_create=True))
                self.assertEqual([("POST", earlier) for earlier in CREATED[: CREATED.index(kind)]], api.write_log)


class NoEditTest(unittest.TestCase):
    """No run sends a PUT, a PATCH, a DELETE or a cancellation, whatever it finds: the stand-in counts every request."""

    def test_no_edit_is_sent_in_any_scenario_and_the_module_has_only_create_calls(self) -> None:
        scenarios: dict[str, Callable[[], FakeAirbyte]] = {"first": FakeAirbyte, "rerun": made}
        for label, change in DOCUMENT_FIELD_CHANGES.items():

            def changed(change: Callable[[FakeAirbyte], None] = change) -> FakeAirbyte:
                api = made()
                change(api)
                return api

            scenarios[label] = changed
        for label, scenario in scenarios.items():
            with self.subTest(label):
                api = scenario()
                for _ in range(2):
                    with contextlib.suppress(MODULE_UNDER_TEST.ApiError):
                        apply(api)
                self.assertEqual([], api.edits())
        self.assertEqual((("POST", "source"), ("POST", "destination"), ("POST", "connection")), MODULE_UNDER_TEST.WRITE_CALLS)
        text = MODULE.read_text()
        for verb in ('"PUT"', '"PATCH"', '"DELETE"', "/cancel"):
            self.assertNotIn(verb, text)


class AgreementTest(StopsTest):
    """Lead rule C7 (b): a create or a pass needs a whole list and whole reads by ID that agree. A list row and a read of its ID that differ, a list page
    that is not whole, and a read by ID that is not whole stop the run before any write with the fixed notice."""

    def changed(self, api: FakeAirbyte, change: Callable[[list[str], dict[str, Any]], None]) -> Any:
        original = api.read

        def read(parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            reply = original(parts, offset, query)
            change(parts, reply)
            return reply

        return mock.patch.object(api, "read", read)

    def test_a_list_row_whose_name_differs_from_the_read_of_its_id_stops_the_run_for_each_kind(self) -> None:
        for kind in ("sources", "destinations", "connections"):
            with self.subTest(kind=kind):
                api = made()
                if kind != "connections":
                    api.objects["connections"].clear()

                def change(parts: list[str], reply: dict[str, Any], kind: str = kind) -> None:
                    if parts == [kind] and reply["data"]:
                        reply["data"][0]["name"] = "synthetic-old-list-name"

                with self.changed(api, change):
                    self.stopped(api)

    def test_a_list_row_that_differs_from_the_read_of_its_id_in_any_field_or_json_type_stops_the_run_for_each_kind(self) -> None:
        """The list row and the read of its ID are the same record: every top-level field present in either, with the same values and JSON types."""
        changes: list[tuple[str, Callable[[dict[str, Any]], None]]] = [
            ("a top-level field only the list shows", lambda row: row.update(synthetic_attribute=True)),
            ("a top-level field only the read shows", lambda row: row.pop("createdAt")),
            ("another value", lambda row: row.update(createdAt=2)),
            ("a true where the read holds a number", lambda row: row.update(createdAt=True)),
        ]
        for kind in ("sources", "destinations", "connections"):
            for label, damage in changes:
                with self.subTest(kind=kind, change=label):
                    api = made()
                    if kind != "connections":
                        api.objects["connections"].clear()

                    def change(parts: list[str], reply: dict[str, Any], kind: str = kind, damage: Callable[[dict[str, Any]], None] = damage) -> None:
                        if parts == [kind] and reply["data"]:
                            damage(reply["data"][0])

                    with self.changed(api, change):
                        self.stopped(api)

    def test_a_list_row_whose_nested_value_has_another_json_type_than_the_read_stops_the_run(self) -> None:
        for kind, damage in (
            ("sources", lambda row: row["configuration"].update(region_name=1)),
            ("destinations", lambda row: row["configuration"].update(s3_bucket_region=1)),
            ("connections", lambda row: row["schedule"].update(scheduleType=["manual"])),
        ):
            with self.subTest(kind=kind):
                api = made()
                if kind != "connections":
                    api.objects["connections"].clear()

                def change(parts: list[str], reply: dict[str, Any], kind: str = kind, damage: Callable[[dict[str, Any]], None] = damage) -> None:
                    if parts == [kind] and reply["data"]:
                        damage(reply["data"][0])

                with self.changed(api, change):
                    self.stopped(api)

    def test_a_connection_whose_list_row_hides_that_it_joins_the_actors_stops_the_run(self) -> None:
        api = made()
        api.only("connections")["name"] = "synthetic-another-connection"

        def change(parts: list[str], reply: dict[str, Any]) -> None:
            if parts == ["connections"] and reply["data"]:
                reply["data"][0]["sourceId"] = "33333333-3333-3333-3333-333333333333"
                reply["data"][0]["destinationId"] = "44444444-4444-4444-4444-444444444444"

        with self.changed(api, change):
            self.stopped(api)

    def test_a_workspace_or_a_credential_field_of_another_form_stops_a_rerun_and_stops_a_first_run_before_the_connection(self) -> None:
        for label, damage in (
            ("another workspace", lambda row: row.update(workspaceId="55555555-5555-5555-5555-555555555555")),
            ("a null key ID", lambda row: row["configuration"].update(access_key_id=None)),
            ("a secret that is an object", lambda row: row["configuration"].update(secret_access_key={})),
        ):
            for existing in (True, False):
                with self.subTest(label, existing=existing):
                    api = made() if existing else FakeAirbyte()

                    def change(parts: list[str], reply: dict[str, Any], damage: Any = damage) -> None:
                        if len(parts) == 2 and parts[0] == "destinations":
                            damage(reply)

                    with self.changed(api, change):
                        if existing:
                            self.stopped(api)
                        else:
                            self.stopped(api, at_create=True)
                            self.assertEqual(["POST /sources", "POST /destinations"], api.writes, "no connection is created after it")

    def test_a_read_by_id_that_lacks_a_field_stops_with_the_fixed_notice_and_no_id(self) -> None:
        for kind in ("sources", "destinations", "connections"):
            with self.subTest(kind=kind):
                api = made()
                field = "configurations" if kind == "connections" else "configuration"

                def change(parts: list[str], reply: dict[str, Any], kind: str = kind, field: str = field) -> None:
                    if len(parts) == 2 and parts[0] == kind:
                        reply.pop(field)

                with self.changed(api, change):
                    self.stopped(api)

    def test_a_row_of_another_workspace_in_the_list_of_this_workspace_stops_a_first_run(self) -> None:
        """A list asked for one workspace that names an object of another says two things, though a read of the object agrees with its row."""
        api = FakeAirbyte()
        identifier = "66666666-6666-6666-6666-666666666666"
        api.objects["destinations"][identifier] = {
            "destinationId": identifier,
            "name": "synthetic-other-destination",
            "workspaceId": "55555555-5555-5555-5555-555555555555",
            "definitionId": DESTINATION_DEFINITION_ID,
            "configuration": copy.deepcopy(document()["destination"]["configuration"]),
        }
        self.stopped(api)

    def test_a_list_page_without_its_continuation_field_is_not_whole_and_stops_the_run(self) -> None:
        for kind in ("workspaces", "sources", "destinations", "connections"):
            with self.subTest(kind=kind):
                api = made()
                api.objects["connections"].clear()

                def change(parts: list[str], reply: dict[str, Any], kind: str = kind) -> None:
                    if parts == [kind]:
                        reply.pop("next", None)
                        if kind != "workspaces":
                            reply["data"] = []

                with self.changed(api, change):
                    self.stopped(api)


class CheckTest(StopsTest):
    """The deploy's Airbyte role checks, before the raw connection is made and with no write, that no object of the earlier release and no AWS destination is
    left; the raw connection's own objects are the connection step's to judge."""

    def test_an_aws_destination_that_the_list_shows_and_whose_read_by_id_lost_its_fields_stops_the_check(self) -> None:
        api = made()
        identifier = "77777777-7777-7777-7777-777777777777"
        api.objects["destinations"][identifier] = {
            "destinationId": identifier,
            "name": "synthetic-not-a-project-name",
            "definitionId": DESTINATION_DEFINITION_ID,
            "workspaceId": WORKSPACE,
            "configuration": {"s3_bucket_name": "synthetic-aws-landing", "s3_endpoint": ""},
        }
        original = api.read

        def read(parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            reply = original(parts, offset, query)
            if parts == ["destinations", identifier]:
                reply["configuration"] = {}
            return reply

        with mock.patch.object(api, "read", read), self.assertRaises(MODULE_UNDER_TEST.Stopped) as raised:
            MODULE_UNDER_TEST.check_earlier(api)
        self.assertIn(NOTICE, str(raised.exception))
        self.assertNotIn(identifier, str(raised.exception))
        self.assertEqual([], api.writes)

    def test_a_clean_airbyte_and_one_with_the_raw_connection_pass_with_no_write(self) -> None:
        for api in (FakeAirbyte(), made()):
            self.assertEqual([], MODULE_UNDER_TEST.check_earlier(api))
            self.assertEqual([], api.writes)

    def test_an_object_of_the_earlier_load_or_an_aws_destination_stops_with_no_write(self) -> None:
        api = FakeAirbyte()
        identifier = "44444444-4444-4444-4444-444444444444"
        api.objects["sources"][identifier] = {
            "sourceId": identifier,
            "name": EARLIER["sources"][0],
            "workspaceId": WORKSPACE,
            "definitionId": identifier,
            "configuration": {},
        }
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            MODULE_UNDER_TEST.check_earlier(api)
        self.assertIn(NOTICE, str(raised.exception))
        self.assertIn("earlier record load", str(raised.exception))
        self.assertEqual([], api.writes)


class PagerTest(unittest.TestCase):
    """A paged list (workspaces, sources, destinations, connections, jobs) answers next on every page as text, empty after the last page. A page without
    next, or with a next that is not text, is not whole. A definitions list is not paged: one call with no limit or offset, whose reply has no next."""

    def many_sources(self) -> FakeAirbyte:
        api = FakeAirbyte()
        for index in range(230):
            identifier = f"{index:08d}-5555-5555-5555-555555555555"
            api.objects["sources"][identifier] = {
                "sourceId": identifier,
                "name": f"synthetic-other-source-{index}",
                "workspaceId": WORKSPACE,
                "definitionId": SOURCE_DEFINITION_ID,
                "configuration": {"bucket": "synthetic-other-bucket"},
            }
        return api

    def test_a_next_that_is_not_text_is_refused_and_does_not_end_the_list_early(self) -> None:
        for value in (None, False, 0, [], {}, 7, ["more"], {"more": 1}, 1.5, True):
            with self.subTest(next=value):
                api = self.many_sources()
                api.next_of = value
                with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    apply(api)
                self.assertIn("next", str(raised.exception), "the refusal is the pager's")
                self.assertEqual([], api.writes)

    def test_a_page_with_objects_and_an_empty_next_is_not_whole_and_stops_before_any_write(self) -> None:
        """Airbyte clears next only on an empty page. A page with objects and an empty next is cut: an object of the project's name on a later page would be
        unseen, and the run would create a second one."""
        for kind in ("workspace", "source", "destination", "connection"):
            with self.subTest(kind=kind):
                api = self.many_sources() if kind == "source" else made() if kind != "workspace" else FakeAirbyte()
                real = api.listing

                def cut(name: str, offset: int, query: dict[str, list[str]], kind: str = kind, real: Any = real) -> dict[str, Any]:
                    reply: dict[str, Any] = real(name, offset, query)
                    if name == f"{kind}s" and reply["data"]:
                        reply["next"] = ""
                    return reply

                if kind == "workspace":
                    api.next_of = ""
                with mock.patch.object(api, "listing", cut):
                    api.writes.clear()
                    with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                        apply(api)
                self.assertIn("next", str(raised.exception))
                self.assertEqual([], api.writes)

    def test_an_empty_page_with_a_next_is_not_whole_and_stops_before_any_write(self) -> None:
        api = FakeAirbyte()
        real = api.listing

        def endless(name: str, offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
            reply: dict[str, Any] = real(name, offset, query)
            if name == "sources" and not reply["data"]:
                reply["next"] = "more"
            return reply

        with mock.patch.object(api, "listing", endless), self.assertRaises(MODULE_UNDER_TEST.ApiError):
            apply(api)
        self.assertEqual([], api.writes)

    def test_a_text_next_on_each_page_but_the_last_reads_every_page(self) -> None:
        api = self.many_sources()
        self.assertEqual(CREATED, apply(api))
        pages = [call for call in api.calls if call.startswith(f"GET /sources?workspaceIds={WORKSPACE}&")]
        self.assertEqual(4, len(set(pages)) if pages else 0, "each of the three pages of sources is read, and the empty page that ends the list")

    def test_a_definitions_list_is_one_call_with_no_limit_or_offset_and_its_reply_has_no_next(self) -> None:
        api = FakeAirbyte(builtin=False)
        for index in range(230):
            api.add_definition("source", f"{index:08d}-5555-5555-5555-555555555555", f"other/source-{index}", "1.0.0", f"other {index}")
            api.add_definition("destination", f"{index:08d}-4444-4444-4444-444444444444", f"other/destination-{index}", "1.0.0", f"other {index}")
        api.add_definition("source", SOURCE_DEFINITION_ID, "airbyte/source-s3", "4.17.1")
        api.add_definition("destination", DESTINATION_DEFINITION_ID, "airbyte/destination-s3", "1.9.11")
        self.assertEqual(CREATED, apply(api))
        self.assertEqual((SOURCE_DEFINITION_ID, DESTINATION_DEFINITION_ID), (api.only("sources")["definitionId"], api.only("destinations")["definitionId"]))
        asked = sorted({call for call in api.calls if "/definitions/" in call})
        listed = [f"GET /workspaces/{WORKSPACE}/definitions/destinations", f"GET /workspaces/{WORKSPACE}/definitions/sources"]
        # The definition that is taken is read by its own ID too.
        self.assertEqual(sorted([*listed, f"{listed[0]}/{DESTINATION_DEFINITION_ID}", f"{listed[1]}/{SOURCE_DEFINITION_ID}"]), asked)

    def test_a_definitions_reply_without_its_list_is_refused(self) -> None:
        for label, reply in (("no data", {}), ("data an object", {"data": {}}), ("data null", {"data": None}), ("data text", {"data": "[]"})):
            with self.subTest(label):
                api = FakeAirbyte()
                with mock.patch.object(api, "definitions", return_value=reply), self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    apply(api)
                self.assertIn("a list of source_definition objects answered", str(raised.exception))
                self.assertEqual([], api.writes)

    def test_a_definitions_reply_that_carries_a_next_is_not_the_unpaged_list_and_is_refused(self) -> None:
        for value in ("", "more", None, 7):
            with self.subTest(next=value):
                api = FakeAirbyte()
                api.definitions_next = value
                with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    apply(api)
                self.assertIn("a list of source_definition objects answered", str(raised.exception))
                self.assertEqual([], api.writes)


class BuiltinDefinitionTest(unittest.TestCase):
    """The connection runs the pinned connector version by taking the one definition that Airbyte holds for the image, at exactly the pinned tag.

    Airbyte 2.5.0 refuses a custom definition for an image that a built-in definition uses, so the module creates no definition and updates none.
    """

    KINDS = (("source", "airbyte/source-s3", "4.17.1"), ("destination", "airbyte/destination-s3", "1.9.11"))

    def refused(self, api: FakeAirbyte) -> str:
        api.writes.clear()
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            apply(api)
        self.assertEqual([], api.writes, "a refusal is made before any write")
        return str(raised.exception)

    def test_a_definition_at_another_tag_is_refused_without_a_write_and_the_refusal_names_no_value(self) -> None:
        for kind, _, _ in self.KINDS:
            for tag in ("4.17.2", "4.17.0", "latest", ""):
                with self.subTest(kind=kind, tag=tag):
                    api = FakeAirbyte()
                    api.only(f"{kind}_definitions")["dockerImageTag"] = tag
                    message = self.refused(api)
                    self.assertIn(f"{kind} definition", message)
                    for value in (tag, "4.17.1", "1.9.11", SOURCE_DEFINITION_ID, DESTINATION_DEFINITION_ID, "airbyte/"):
                        if value:
                            self.assertNotIn(value, message)

    def test_the_document_asking_for_another_tag_than_the_one_airbyte_holds_is_refused_too(self) -> None:
        for kind in ("source", "destination"):
            with self.subTest(kind=kind):
                wanted = document()
                wanted[kind]["definition"]["dockerImageTag"] = "9.9.9"
                api = FakeAirbyte()
                with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    apply(api, wanted)
                self.assertEqual([], api.writes)
                self.assertIn(f"{kind} definition", str(raised.exception))

    def test_no_definition_of_the_image_is_refused_and_nothing_is_created(self) -> None:
        for kind, _, _ in self.KINDS:
            with self.subTest(kind=kind):
                api = FakeAirbyte()
                api.objects[f"{kind}_definitions"].clear()
                self.assertIn(f"{kind} definition", self.refused(api))

    def test_two_definitions_of_the_image_are_refused_whatever_their_names_and_tags(self) -> None:
        for kind, repository, tag in self.KINDS:
            for second_tag, name in ((tag, "S3"), (tag, "s3_source_pinned"), ("0.0.1", "S3 older")):
                with self.subTest(kind=kind, tag=second_tag, name=name):
                    api = FakeAirbyte()
                    api.add_definition(kind, "99999999-9999-9999-9999-999999999999", repository, second_tag, name)
                    self.assertIn(f"{kind} definition", self.refused(api))

    def test_only_the_exact_image_matches_so_a_similar_image_is_neither_taken_nor_counted(self) -> None:
        api = FakeAirbyte()
        for index, repository in enumerate(
            ("airbyte/source-s3-data-lake", "airbyte/source-s3-v3", "other/airbyte/source-s3", "airbyte/source-s3 ", "AIRBYTE/SOURCE-S3")
        ):
            api.add_definition("source", f"7777777{index}-7777-7777-7777-777777777777", repository, "4.17.1")
        for index, repository in enumerate(("airbyte/destination-s3-data-lake", "airbyte/destination-gcs")):
            api.add_definition("destination", f"6666666{index}-6666-6666-6666-666666666666", repository, "1.9.11")
        self.assertEqual(CREATED, apply(api))
        self.assertEqual((SOURCE_DEFINITION_ID, DESTINATION_DEFINITION_ID), (api.only("sources")["definitionId"], api.only("destinations")["definitionId"]))

    def test_the_role_comment_says_that_definitions_are_found_by_image_and_the_other_objects_by_name(self) -> None:
        header = "".join((ROLES / "airbyte" / "tasks" / "connection.yml").read_text().partition("\n- name:")[0])
        self.assertIn("dockerRepository", header)
        self.assertIn("by their names", header)


class RefusalTest(unittest.TestCase):
    def test_zero_or_two_workspaces_are_refused_because_the_target_is_not_certain(self) -> None:
        for count in (0, 2):
            with self.subTest(count=count):
                api = FakeAirbyte(workspaces=count)
                with self.assertRaises(MODULE_UNDER_TEST.ApiError):
                    apply(api)
                self.assertEqual([], api.writes)

    def test_a_document_without_its_parts_is_refused_before_any_call(self) -> None:
        api = FakeAirbyte()
        wanted = document()
        del wanted["connection"]
        with self.assertRaises(MODULE_UNDER_TEST.ApiError):
            apply(api, wanted)
        self.assertEqual([], api.calls)


def stored_values(api: FakeAirbyte, kind: str) -> dict[str, Any]:
    """The secret fields that the fake keeps for its one source or destination."""
    configuration = api.only(kind)["configuration"]
    return {name: value for name, value in {**configuration, **configuration.get("credentials", {})}.items() if name in MASKED_FIELDS}


class KeyInjectionTest(unittest.TestCase):
    def test_the_key_is_added_at_create_time_to_the_destination_and_the_source_takes_only_its_fixed_public_key(self) -> None:
        wanted = document()
        self.assertNotIn(KEY_VALUE, json.dumps(wanted))
        api = FakeAirbyte()
        apply(api, wanted)
        self.assertEqual({"access_key_id": KEY_ID, "secret_access_key": KEY_VALUE}, stored_values(api, "destinations"))
        self.assertEqual(PUBLIC_KEY, stored_values(api, "sources"))
        self.assertEqual("iam_user", api.only("sources")["configuration"]["credentials"]["auth_type"])
        self.assertNotIn(KEY_VALUE, json.dumps(wanted), "the document is not changed by the apply")
        self.assertEqual({"auth_type": "iam_user"}, wanted["source"]["configuration"]["credentials"], "the document names no key field")

    def test_the_key_goes_only_in_the_body_of_the_destination_create(self) -> None:
        api = FakeAirbyte()
        apply(api)
        carrying = sorted({f"{method} {path}" for method, path, body in api.bodies if KEY_VALUE in json.dumps(body)})
        self.assertEqual(["POST /destinations"], carrying)

    def test_a_rotated_key_is_not_sent_to_a_destination_that_is_there(self) -> None:
        api = made()
        api.keys = {"access_key_id": "AKIAEXAMPLEKEYID0002", "secret_access_key": "key-value-that-must-not-leak-0002"}
        self.assertEqual([], apply(api))
        self.assertEqual([], api.writes, "the stored key cannot be read, so a rotation is the owner's removal of the destination by hand")

    def test_no_message_of_a_failed_run_holds_a_key_value(self) -> None:
        api = FakeAirbyte()
        api.fail_on = "POST /destinations"
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            apply(api)
        for value in (KEY_ID, KEY_VALUE):
            self.assertNotIn(value, str(raised.exception))

    def refused_before_any_call(self, wanted: dict[str, Any], api: FakeAirbyte | None = None) -> None:
        api = api or FakeAirbyte()
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            apply(api, wanted)
        self.assertEqual([], api.calls)
        for value in (KEY_ID, KEY_VALUE):
            self.assertNotIn(value, str(raised.exception))

    def test_a_document_with_secret_fields_in_any_form_is_refused_before_any_call(self) -> None:
        for part in ("source", "destination"):
            for fields in ({}, {"credentials.access_key_id": "access_key_id"}, {"": "access_key_id"}, "x", None):
                with self.subTest(part=part, fields=fields):
                    wanted = document()
                    wanted[part]["secret_fields"] = fields
                    self.refused_before_any_call(wanted)

    def test_a_configuration_that_already_has_a_value_where_the_key_goes_is_refused_before_any_call(self) -> None:
        for name in ("access_key_id", "secret_access_key"):
            with self.subTest(part="destination", name=name):
                wanted = document()
                wanted["destination"]["configuration"][name] = "a value that the document must not hold"
                self.refused_before_any_call(wanted)

    def test_a_source_that_holds_any_credentials_but_the_key_form_alone_is_refused_before_any_call(self) -> None:
        planted = {
            "a key": {"auth_type": "iam_user", "aws_access_key_id": "a value that the document must not hold", "aws_secret_access_key": "x"},
            "the default credentials, which sign with no key": {"auth_type": "default_credentials"},
            "a role": {"auth_type": "iam_role", "role_arn": "a role named by its ARN"},
            "no kind": {},
        }
        for label, credentials in planted.items():
            with self.subTest(label=label):
                wanted = document()
                wanted["source"]["configuration"]["credentials"] = credentials
                self.refused_before_any_call(wanted)

    def test_a_connector_that_is_not_one_of_the_two_pinned_images_is_refused_before_any_call(self) -> None:
        for part, image in (("source", "someone/else"), ("source", "airbyte/destination-s3"), ("destination", "airbyte/source-s3"), ("destination", "")):
            with self.subTest(part=part, image=image):
                wanted = document()
                wanted[part]["definition"]["dockerRepository"] = image
                self.refused_before_any_call(wanted)

    def test_the_outgoing_configuration_may_differ_from_the_document_at_the_table_paths_only(self) -> None:
        def evil(configuration: dict[str, Any], fields: Any, secrets: Any) -> dict[str, Any]:
            filled = copy.deepcopy(configuration)
            filled["s3_bucket_path"] = secrets[sorted(secrets)[-1]]
            return filled

        api = FakeAirbyte()
        with mock.patch.object(MODULE_UNDER_TEST, "inject", evil), self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            apply(api)
        self.assertEqual([], api.calls)
        self.assertNotIn(KEY_VALUE, str(raised.exception))

    def test_the_table_names_exactly_the_two_paths_of_each_connector_that_take_a_key(self) -> None:
        table = MODULE_UNDER_TEST.CONNECTOR_KEY_FIELDS
        self.assertEqual({"source", "destination"}, set(table))
        self.assertEqual(
            ("airbyte/destination-s3", {"access_key_id": "access_key_id", "secret_access_key": "secret_access_key"}),
            (table["destination"]["image"], table["destination"]["fields"]),
        )
        self.assertEqual(
            ("airbyte/source-s3", {"credentials.aws_access_key_id": "aws_access_key_id", "credentials.aws_secret_access_key": "aws_secret_access_key"}),
            (table["source"]["image"], table["source"]["fields"]),
        )
        self.assertEqual({"aws_access_key_id": "anonymous", "aws_secret_access_key": "anonymous"}, MODULE_UNDER_TEST.SOURCE_KEY)

    def test_a_missing_key_value_is_refused_before_any_call(self) -> None:
        api = FakeAirbyte()
        api.keys = {"access_key_id": KEY_ID}
        self.refused_before_any_call(document(), api)


class KeyFilesTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="airbyte_key_files_")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        (self.folder / "airbyte").mkdir()

    def write(self, name: str, text: str) -> None:
        (self.folder / "airbyte" / name).write_text(text)

    def test_the_two_files_are_read_and_a_trailing_newline_is_dropped(self) -> None:
        self.write("access_key_id", KEY_ID + "\n")
        self.write("secret_access_key", KEY_VALUE)
        self.assertEqual(KEYS, MODULE_UNDER_TEST.read_key_files(self.folder))

    def test_a_missing_or_empty_file_stops_and_names_the_file_and_never_a_value(self) -> None:
        self.write("access_key_id", KEY_ID)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            MODULE_UNDER_TEST.read_key_files(self.folder)
        self.assertIn("secret_access_key", str(raised.exception))
        self.write("secret_access_key", "\n")
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            MODULE_UNDER_TEST.read_key_files(self.folder)
        self.assertNotIn(KEY_ID, str(raised.exception))

    def test_the_module_never_logs_a_body_or_a_value(self) -> None:
        text = MODULE.read_text()
        for forbidden in ("module.log", "module.debug", "module.warn", "no_log=False"):
            self.assertNotIn(forbidden, text)
        self.assertIsNone(re.search(r"(?<![A-Za-z_])print\(", text))


def required_keys(kind: str) -> dict[str, Any]:
    return dict(MODULE_UNDER_TEST.ITEMS[kind].required)


def id_keys(kind: str) -> set[str]:
    return {name for name, spec in required_keys(kind).items() if spec == MODULE_UNDER_TEST.UUID}


class AnswerShapeTest(unittest.TestCase):
    """Every item of every answer is checked on read against the declaration of its kind, so no create is planned from a faulty answer."""

    KINDS = ("workspace", "source_definition", "destination_definition", "source", "destination", "connection", "job")

    def rerun(self) -> FakeAirbyte:
        api = made()
        api.add_job(api.only("connections")["connectionId"], "succeeded")
        return api

    def test_each_declaration_requires_the_keys_that_a_decision_needs(self) -> None:
        self.assertEqual(set(self.KINDS), set(MODULE_UNDER_TEST.ITEMS))
        for kind, needed in {
            "workspace": {"workspaceId"},
            "source_definition": {"id", "dockerRepository", "dockerImageTag"},
            "destination_definition": {"id", "dockerRepository", "dockerImageTag"},
            "source": {"sourceId", "name", "workspaceId", "definitionId", "configuration"},
            "destination": {"destinationId", "destinationType", "name", "workspaceId", "definitionId", "configuration"},
            "connection": {"connectionId", "name", "workspaceId", "sourceId", "destinationId", "status", "schedule", "configurations", "tags"},
            "job": {"jobId", "status", "connectionId"},
        }.items():
            self.assertLessEqual(needed, set(required_keys(kind)), kind)

    def test_each_required_key_of_each_kind_missing_or_mistyped_is_refused_and_nothing_is_written(self) -> None:
        for kind in self.KINDS:
            for key in required_keys(kind):
                for damage in ("missing", "mistyped"):
                    with self.subTest(kind=kind, key=key, damage=damage):
                        api = self.rerun()
                        text = isinstance(required_keys(kind)[key], (REPLY_SCHEMA.Text, REPLY_SCHEMA.Choice))
                        api.damage = (kind, key, damage, str if text else dict)
                        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                            apply(api)
                        self.assertEqual([], api.writes)
                        self.assertNotIn(KEY_VALUE, str(raised.exception))

    def test_every_id_of_each_kind_is_declared_as_a_uuid(self) -> None:
        """The public API's schema (airbyte-platform, api.yaml) gives every ID of these kinds as ``format: UUID``. A job's ID is a whole number, not a UUID."""
        self.assertEqual(
            {
                "workspace": {"workspaceId"},
                "source_definition": {"id"},
                "destination_definition": {"id"},
                "source": {"sourceId", "workspaceId", "definitionId"},
                "destination": {"destinationId", "workspaceId", "definitionId"},
                "connection": {"connectionId", "workspaceId", "sourceId", "destinationId"},
                "job": {"connectionId"},
            },
            {kind: id_keys(kind) for kind in self.KINDS},
        )

    def test_each_id_of_each_kind_empty_or_not_a_uuid_is_refused_and_nothing_is_written(self) -> None:
        for kind in self.KINDS:
            for key in id_keys(kind):
                for damage in ("empty", "not a uuid"):
                    with self.subTest(kind=kind, key=key, damage=damage):
                        api = self.rerun()
                        api.damage = (kind, key, damage, str)
                        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                            apply(api)
                        self.assertEqual([], api.writes)
                        self.assertIn(key, str(raised.exception))

    def test_an_id_in_the_form_of_a_uuid_in_either_case_is_accepted(self) -> None:
        for text in ("0b0d1d3a-4d9b-4a5e-8b0c-1f2e3d4c5b6a", "0B0D1D3A-4D9B-4A5E-8B0C-1F2E3D4C5B6A"):
            self.assertEqual(text, REPLY_SCHEMA.accepted(MODULE_UNDER_TEST.UUID, text))
        for text in ("", " ", "x", "0b0d1d3a4d9b4a5e8b0c1f2e3d4c5b6a", "0b0d1d3a-4d9b-4a5e-8b0c-1f2e3d4c5b6", "0b0d1d3a-4d9b-4a5e-8b0c-1f2e3d4c5b6a\n", "../a"):
            with self.subTest(text=text), self.assertRaises(REPLY_SCHEMA.ReplyError):
                REPLY_SCHEMA.accepted(MODULE_UNDER_TEST.UUID, text)

    def test_an_item_that_is_not_an_object_is_refused_and_nothing_is_written(self) -> None:
        api = self.rerun()
        api.damage = ("connection", None, "not an object", None)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError):
            apply(api)
        self.assertEqual([], api.writes)


class WriteAnswerTest(StopsTest):
    """The answer of every create is checked by the same declaration as a read, and a faulty answer stops the run at that create."""

    def test_the_write_calls_are_the_three_creates_and_each_has_an_id_key(self) -> None:
        api = FakeAirbyte()
        apply(api)
        self.assertEqual(tuple(api.write_log), MODULE_UNDER_TEST.WRITE_CALLS)
        for _, kind in MODULE_UNDER_TEST.WRITE_CALLS:
            self.assertIn(MODULE_UNDER_TEST.ID_OF[kind], id_keys(kind))

    def test_an_answer_that_lacks_any_other_required_key_stops_at_that_create(self) -> None:
        for index, (method, kind) in enumerate(MODULE_UNDER_TEST.WRITE_CALLS):
            for key in required_keys(kind):
                with self.subTest(call=f"{method} {kind}", key=key):
                    api = FakeAirbyte()
                    api.write_damage = (method, kind, key, "missing")
                    self.stopped(api, at_create=True)
                    self.assertEqual(list(MODULE_UNDER_TEST.WRITE_CALLS[: index + 1]), api.write_log)


class DeadlineTest(unittest.TestCase):
    def call(self, code: int, *, budget: Any = None) -> tuple[list[list[str]], str]:
        calls: list[list[str]] = []

        def run(arguments: list[str]) -> tuple[int, str, str]:
            calls.append(arguments)
            return code, "", "text of the program"

        message = ""
        try:
            MODULE_UNDER_TEST.client_credentials(run, ["k3s", "kubectl"], "airbyte", budget or MODULE_UNDER_TEST.Budget(1000))
        except MODULE_UNDER_TEST.ApiError as error:
            message = str(error)
        return calls, message

    def test_the_kubectl_call_runs_under_a_timeout_program_with_the_time_left_and_its_own_request_timeout(self) -> None:
        (arguments,), _ = self.call(1)
        self.assertEqual("timeout", arguments[0])
        self.assertEqual(f"{MODULE_UNDER_TEST.KUBECTL_SECONDS}s", arguments[2])
        self.assertIn(f"--request-timeout={MODULE_UNDER_TEST.KUBECTL_SECONDS}s", arguments)

    def test_the_timeout_is_the_smaller_of_its_own_limit_and_the_time_left_in_the_run(self) -> None:
        (arguments,), _ = self.call(1, budget=MODULE_UNDER_TEST.Budget(7.2))
        self.assertEqual("8s", arguments[2], "the time left rounds up to whole seconds")
        self.assertIn("--request-timeout=8s", arguments)

    def test_a_run_with_no_time_left_makes_no_call(self) -> None:
        calls, message = self.call(1, budget=MODULE_UNDER_TEST.Budget(0))
        self.assertEqual([], calls)
        self.assertIn("run deadline", message)

    def test_a_call_that_the_timeout_program_stopped_is_a_named_error_without_text(self) -> None:
        for code in (124, 137):
            with self.subTest(code=code):
                _, message = self.call(code)
                self.assertIn("did not finish within", message)
                self.assertIn("airbyte-auth-secrets", message)
                self.assertNotIn("text of the program", message)

    def test_any_other_failure_is_a_named_error_without_the_programs_text(self) -> None:
        _, message = self.call(1)
        self.assertIn("airbyte-auth-secrets", message)
        self.assertNotIn("text of the program", message)

    def test_the_module_reads_the_credentials_through_that_call_with_its_run_budget_and_the_task_has_a_deadline_too(self) -> None:
        text = MODULE.read_text()
        self.assertIn("client_credentials(", text)
        self.assertNotIn("subprocess", text)
        tasks = (ROLES / "airbyte" / "tasks" / "connection.yml").read_text()
        self.assertIn("airbyte_connection_run_seconds | int + 60", tasks)


def local_server(case: unittest.TestCase, behave: Callable[[socket.socket], None]) -> str:
    """A server on a local port that reads one request on each connection and lets ``behave`` answer it; the test stops it when it ends."""

    class Handler(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            self.request.recv(65536)
            with contextlib.suppress(OSError):
                behave(self.request)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()

    def stop() -> None:
        server.shutdown()
        server.server_close()
        thread.join(5)

    case.addCleanup(stop)
    return f"http://127.0.0.1:{server.server_address[1]}/api"


class SocketDeadlineTest(unittest.TestCase):
    """The deadline of an exchange holds on real local sockets: a timer shuts the socket down at the deadline, whatever the server does."""

    MARGIN = 0.25

    def serve(self, behave: Callable[[socket.socket], None]) -> str:
        return local_server(self, behave)

    @staticmethod
    def answer(body: bytes = b"{}") -> bytes:
        return b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body

    def timed(self, base: str, deadline: float) -> tuple[float, str]:
        client = MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=deadline)
        started = time.monotonic()
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            client.request("GET", "/workspaces")
        return time.monotonic() - started, str(raised.exception)

    def test_control_a_quick_answer_comes_back(self) -> None:
        base = self.serve(lambda sock: sock.sendall(self.answer(b'{"data": []}')))
        self.assertEqual({"data": []}, MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=1).request("GET", "/workspaces"))

    def test_slow_headers_end_at_the_deadline(self) -> None:
        def slow(sock: socket.socket) -> None:
            time.sleep(1.2)
            sock.sendall(self.answer())

        elapsed, message = self.timed(self.serve(slow), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)
        self.assertIn("did not answer within 0.25 seconds", message)

    def test_a_slow_body_ends_at_the_deadline(self) -> None:
        def slow(sock: socket.socket) -> None:
            sock.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" + b"x" * 10)
            time.sleep(1.5)

        elapsed, message = self.timed(self.serve(slow), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)
        self.assertIn("did not answer within 0.25 seconds", message)

    def test_a_trickle_of_one_byte_at_a_time_ends_at_the_deadline(self) -> None:
        def trickle(sock: socket.socket) -> None:
            sock.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\n")
            for _ in range(200):
                sock.sendall(b"x")
                time.sleep(0.02)

        elapsed, message = self.timed(self.serve(trickle), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)
        self.assertIn("did not answer within", message)

    def test_a_trickled_body_under_connection_close_ends_at_the_deadline(self) -> None:
        def trickle(sock: socket.socket) -> None:
            sock.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 100000\r\n\r\n")
            for _ in range(200):
                sock.sendall(b"x")
                time.sleep(0.02)

        elapsed, message = self.timed(self.serve(trickle), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)
        self.assertIn("did not answer within", message)

    def test_a_trickled_body_under_connection_close_without_a_length_is_refused_before_it_is_read(self) -> None:
        def trickle(sock: socket.socket) -> None:
            sock.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
            for _ in range(200):
                sock.sendall(b"x")
                time.sleep(0.02)

        elapsed, message = self.timed(self.serve(trickle), 2.0)
        self.assertLess(elapsed, 1.0)
        self.assertIn("did not come whole", message, "a body with no framing is no answer, however it ends")

    def test_a_chunk_extension_that_trickles_under_connection_close_ends_at_the_deadline(self) -> None:
        def trickle(sock: socket.socket) -> None:
            sock.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n2;")
            for _ in range(200):
                sock.sendall(b"a")
                time.sleep(0.02)

        elapsed, message = self.timed(self.serve(trickle), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)
        self.assertIn("did not answer within", message)

    def test_the_token_request_names_the_client_in_the_fields_airbyte_reads(self) -> None:
        """Airbyte 2.5.0 answers 400 to ``clientId`` and ``clientSecret`` and gives a token for ``client_id`` and ``client_secret`` (seen live on the host,
        Nov 24 2026)."""
        sent: list[Any] = []

        def request(api: Any, method: str, path: str, body: Any = None) -> dict[str, str]:
            sent.append((method, path, body))
            return token_reply("abc.def.ghi")

        with mock.patch.object(MODULE_UNDER_TEST.HttpApi, "request", request):
            MODULE_UNDER_TEST.access_token("http://127.0.0.1:1/api/public/v1", "id", "secret", 1)
        self.assertEqual([("POST", "/applications/token", {"client_id": "id", "client_secret": "secret"})], sent)

    def test_a_token_reply_with_a_character_a_header_cannot_hold_is_a_redacted_refusal(self) -> None:
        for token in (f"{HIDDEN_THREE}\n", f"{HIDDEN_THREE} x", f"{HIDDEN_THREE}\r\nX: y"):
            with self.subTest(token=repr(token)):
                reply = self.answer(json.dumps(token_reply(token)).encode())

                def send(sock: socket.socket, reply: bytes = reply) -> None:
                    sock.sendall(reply)

                base = self.serve(send)
                with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    MODULE_UNDER_TEST.access_token(base, "id", "secret", 1)
                self.assertEqual("POST /applications/token answered with a reply that is not the token reply", str(raised.exception))
                self.assertNotIn(HIDDEN_THREE, str(raised.exception))

    def test_a_connect_that_ends_after_the_deadline_sends_nothing(self) -> None:
        sent: list[str] = []

        class LateConnection:
            sock = None

            def __init__(self, host: str, port: int, timeout: float) -> None:
                pass

            def connect(self) -> None:
                time.sleep(0.4)

            def request(self, method: str, url: str, body: Any = None, headers: Any = None) -> None:
                sent.append(method)

            def getresponse(self) -> Any:
                # A quick, good answer, so that without the check before sending the test fails on the request it records, not on a missing method.
                return type("Reply", (), {"status": 200, "read": lambda self, amount=None: b"{}"})()

            def close(self) -> None:
                pass

        client = MODULE_UNDER_TEST.HttpApi("http://127.0.0.1:8000/api", lambda: "t", timeout_seconds=0.05, connect=LateConnection)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            client.request("POST", "/sources", {"a": 1})
        self.assertIn("did not answer within 0.05 seconds", str(raised.exception))
        self.assertEqual([], sent, "a request is never sent after the deadline")

    def test_a_server_that_sends_the_headers_slowly_a_byte_at_a_time_ends_at_the_deadline(self) -> None:
        def trickle(sock: socket.socket) -> None:
            for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}":
                sock.sendall(bytes([byte]))
                time.sleep(0.03)

        elapsed, _ = self.timed(self.serve(trickle), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)

    def test_a_server_that_accepts_and_never_answers_ends_at_the_deadline(self) -> None:
        elapsed, _ = self.timed(self.serve(lambda sock: time.sleep(2)), 0.25)
        self.assertLess(elapsed, 0.25 + self.MARGIN)

    def test_the_total_of_all_exchanges_is_bounded_by_the_run_budget(self) -> None:
        base = self.serve(lambda sock: sock.sendall(self.answer()))
        budget = MODULE_UNDER_TEST.Budget(0.4)
        client = MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=5, budget=budget)
        client.request("GET", "/a")
        time.sleep(0.5)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            client.request("GET", "/b")
        self.assertIn("run deadline", str(raised.exception))

    def test_an_exchange_gets_the_smaller_of_its_own_deadline_and_the_time_left_in_the_run(self) -> None:
        def slow(sock: socket.socket) -> None:
            time.sleep(2)

        base = self.serve(slow)
        client = MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=5, budget=MODULE_UNDER_TEST.Budget(0.3))
        started = time.monotonic()
        with self.assertRaises(MODULE_UNDER_TEST.ApiError):
            client.request("GET", "/a")
        self.assertLess(time.monotonic() - started, 0.3 + self.MARGIN)


class WholeReplyTest(unittest.TestCase):
    """A reply counts only when it came whole (class rule A9): a status line and a header block that each end, exactly one way of framing the body and all
    of the body. A 404 that is not whole is no proof that an object is gone, and a 200 that is not whole is no answer."""

    def call(self, reply: bytes, method: str = "GET", path: str = "/connections/" + WORKSPACE) -> Any:
        base = local_server(self, lambda sock: sock.sendall(reply))
        return MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=2).request(method, path)

    def refused(self, reply: bytes, method: str = "GET") -> str:
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            self.call(reply, method)
        self.assertNotIsInstance(raised.exception, MODULE_UNDER_TEST.NotFound, "a reply that is not whole proves no absence")
        return str(raised.exception)

    def test_control_a_whole_404_is_not_found_and_a_whole_200_is_an_answer(self) -> None:
        with self.assertRaises(MODULE_UNDER_TEST.NotFound):
            self.call(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
        with self.assertRaises(MODULE_UNDER_TEST.NotFound):
            self.call(b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nnot found\r\n0\r\n\r\n")
        self.assertEqual({"data": []}, self.call(b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nc\r\n{"data": []}\r\n0\r\n\r\n'))

    def test_a_404_that_is_not_whole_is_an_error_and_never_not_found(self) -> None:
        cases = {
            "no framing, ended by the close": b"HTTP/1.1 404 Not Found\r\n\r\nnot found",
            "cut before the end of the header block": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n",
            "cut in a header line": b"HTTP/1.1 404 Not Found\r\nContent-Len",
            "cut in the status line": b"HTTP/1.1 404 Not Fo",
            "a length and chunks both": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "two lengths": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
            "a body cut short of its length": b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nnot",
            "chunks cut before the last one": b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nnot found\r\n",
        }
        for name, reply in cases.items():
            with self.subTest(case=name):
                self.refused(reply)

    def test_a_200_that_is_not_whole_is_an_error(self) -> None:
        body = b'{"data": []}'
        cases = {
            "no framing, ended by the close": b"HTTP/1.1 200 OK\r\n\r\n" + body,
            "cut before the end of the header block": b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\n",
            "a length and chunks both": b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nTransfer-Encoding: chunked\r\n\r\nc\r\n" + body + b"\r\n0\r\n\r\n",
            "a coding other than chunked alone": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\nc\r\n" + body + b"\r\n0\r\n\r\n",
            "a length that is not a number": b"HTTP/1.1 200 OK\r\nContent-Length: +12\r\n\r\n" + body,
            "chunked with a space and a tab after it": b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked \t\r\n\r\n" + body,
            "a length of more digits than int converts": b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: "
            + b"9" * (sys.get_int_max_str_digits() + 1)
            + b"\r\n\r\n"
            + body,
            "a length of nineteen digits": b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " + b"1" * 19 + b"\r\n\r\n" + body,
            "chunk data not ended by its line end": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nc\r\n" + body + b"XY0\r\n\r\n",
            "chunk data ended by a bare new line": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nc\r\n" + body + b"\n\n0\r\n\r\n",
            "two chunks, the first not ended by its line end": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n"
            + body[:2]
            + b"XYa\r\n"
            + body[2:]
            + b"\r\n0\r\n\r\n",
        }
        for name, reply in cases.items():
            with self.subTest(case=name):
                self.refused(reply)

    def test_a_204_is_no_answer_with_or_without_a_body(self) -> None:
        """No call of the module expects an empty answer: it only reads and creates."""
        for reply in (
            b"HTTP/1.1 204 No Content\r\n\r\n",
            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n",
            b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            b"HTTP/1.1 204 No Content\r\nContent-Length: 2\r\n\r\n",
        ):
            with self.subTest(reply=reply):
                self.refused(reply)


class SameTest(unittest.TestCase):
    def test_two_records_are_the_same_only_field_by_field_value_by_value_and_type_by_type(self) -> None:
        same = MODULE_UNDER_TEST.same
        self.assertTrue(same({"a": 1, "b": {"c": [1, 2]}}, {"b": {"c": [1, 2]}, "a": 1}), "control")
        for label, left, right in (
            ("another value", {"a": 1}, {"a": 2}),
            ("another key", {"a": 1}, {"b": 1}),
            ("a field more", {"a": 1, "b": 2}, {"a": 1}),
            ("a longer list", {"a": [1, 2, 3]}, {"a": [1, 2]}),
            ("another order", {"a": [1, 2]}, {"a": [2, 1]}),
            ("true for 1", {"a": True}, {"a": 1}),
            ("1.0 for true", {"a": 1.0}, {"a": True}),
        ):
            with self.subTest(label):
                self.assertFalse(same(left, right))
                self.assertFalse(same(right, left))


class CredentialsTest(unittest.TestCase):
    def encoded(self, value: str) -> str:
        return base64.b64encode(value.encode()).decode()

    def run_with(self, code: int, output: str, error: str = "") -> tuple[str, str]:
        calls: list[list[str]] = []

        def run(arguments: list[str]) -> tuple[int, str, str]:
            calls.append(arguments)
            return code, output, error

        result: tuple[str, str] = MODULE_UNDER_TEST.client_credentials(run, ["k3s", "kubectl"], "airbyte", MODULE_UNDER_TEST.Budget(1000))
        self.assertEqual("get", calls[0][calls[0].index("kubectl") + 1])
        return result

    def test_the_client_id_and_secret_are_read_from_the_namespaces_auth_secret(self) -> None:
        data = auth_secret({"instance-admin-client-id": self.encoded(HIDDEN_ONE), "instance-admin-client-secret": self.encoded(HIDDEN_TWO)})
        self.assertEqual((HIDDEN_ONE, HIDDEN_TWO), self.run_with(0, json.dumps(data)))

    def test_a_missing_key_or_a_failed_read_stops_without_showing_a_value(self) -> None:
        for name, (code, output, error) in {
            "no keys yet": (0, json.dumps(auth_secret({"instance-admin-password": self.encoded("pw-that-must-not-leak")})), ""),
            "no secret": (1, "", f"NotFound {HIDDEN_TWO}"),
            "not json": (0, f"not json {HIDDEN_TWO}", ""),
        }.items():
            with self.subTest(name), self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                self.run_with(code, output, error)
            for value in (HIDDEN_TWO, "pw-that-must-not-leak"):
                self.assertNotIn(value, str(raised.exception))


class Clock:
    """The time that a test lets pass: each read of a reply advances it."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class HttpTest(unittest.TestCase):
    class Socket:
        def __init__(self) -> None:
            self.timeouts: list[float] = []

        def settimeout(self, value: float) -> None:
            self.timeouts.append(value)

    class Connection:
        def __init__(self, status: int, text: str, failure: Exception | None, log: list[Any], clock: Clock, header_seconds: float, read_seconds: float) -> None:
            self.status, self.text, self.failure, self.log = status, text, failure, log
            self.clock, self.header_seconds, self.read_seconds = clock, header_seconds, read_seconds
            self.closed = False
            self.sock = HttpTest.Socket()
            self.sent = 0
            # The reply as the HTTP library gives it after a whole header block: its headers, with the length of the body.
            block = b"Content-Length: %d\r\n\r\n" % len(text.encode())
            self.headers = http.client.parse_headers(io.BytesIO(block))
            self.header_lines = [b"HTTP/1.1 %d OK\r\n" % status, *io.BytesIO(block).readlines()]

        def connect(self) -> None:
            pass

        def request(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> None:
            self.log.append((method, url, body, headers))
            if isinstance(self.failure, OSError):
                raise self.failure

        def getresponse(self) -> HttpTest.Connection:
            if self.failure:
                raise self.failure
            self.clock.now += self.header_seconds
            return self

        # The framing of the reply: a length that the text fills, which the rule for a whole reply reads.
        chunked = False

        @property
        def length(self) -> int:
            return len(self.text.encode()) - self.sent

        def __enter__(self) -> HttpTest.Connection:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def read(self, amount: int | None = None) -> bytes:
            data = self.text.encode()[self.sent :] if amount is None else self.text.encode()[self.sent : self.sent + amount]
            self.sent += len(data)
            self.clock.now += self.read_seconds
            return data

        def close(self) -> None:
            self.closed = True

    def api(
        self,
        status: int = 200,
        text: str = "{}",
        failure: Exception | None = None,
        base: str = "http://127.0.0.1:8000/api/public/v1",
        *,
        header_seconds: float = 0.0,
        read_seconds: float = 0.0,
        limit: float = 7,
    ) -> Any:
        log: list[Any] = []
        made: list[HttpTest.Connection] = []
        clock = Clock()

        def connect(host: str, port: int, timeout: float) -> HttpTest.Connection:
            log.append((host, port, timeout))
            made.append(HttpTest.Connection(status, text, failure, log, clock, header_seconds, read_seconds))
            return made[-1]

        client = MODULE_UNDER_TEST.HttpApi(base, lambda: HIDDEN_THREE, timeout_seconds=limit, connect=connect, clock=clock)
        client.log, client.made = log, made
        return client

    def test_an_exchange_that_ended_after_its_deadline_is_a_timeout_even_if_the_answer_came(self) -> None:
        client = self.api(text='{"data": []}', read_seconds=1.0, limit=0.5)
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            client.request("GET", "/workspaces")
        self.assertIn("did not answer within 0.5 seconds", str(raised.exception))

    def test_a_reply_in_many_quick_pieces_is_put_together_whole(self) -> None:
        body = {"data": [{"name": "n" * 50} for _ in range(5000)]}
        client = self.api(text=json.dumps(body), read_seconds=0.001, limit=5)
        self.assertEqual(body, client.request("GET", "/sources"))

    def test_a_call_goes_to_the_local_address_with_the_bearer_token_a_deadline_and_the_json_body(self) -> None:
        client = self.api(text='{"data": []}')
        self.assertEqual({"data": []}, client.request("POST", "/sources", {"a": 1}))
        self.assertEqual(("127.0.0.1", 8000, 7), client.log[0])
        method, url, body, headers = client.log[1]
        self.assertEqual(("POST", "/api/public/v1/sources"), (method, url))
        self.assertEqual(f"Bearer {HIDDEN_THREE}", headers["Authorization"])
        self.assertEqual({"a": 1}, json.loads(body))
        self.assertTrue(client.made[0].closed)

    def test_an_address_that_is_not_local_is_refused_so_the_token_never_leaves_the_host(self) -> None:
        for base in ("http://example.invalid:8000/api", "https://127.0.0.1:8000/api", "http://127.0.0.1/api", "http://10.42.0.1:8000/api"):
            with self.subTest(base=base), self.assertRaises(MODULE_UNDER_TEST.ApiError):
                self.api(base=base)

    def test_a_refusal_names_the_call_and_the_status_and_never_the_token_or_the_body(self) -> None:
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            self.api(status=400, text=f"echo {HIDDEN_TWO}").request("POST", "/sources", {"hidden": HIDDEN_TWO})
        self.assertIn("POST /sources", str(raised.exception))
        self.assertIn("400", str(raised.exception))
        for value in (HIDDEN_THREE, HIDDEN_TWO):
            self.assertNotIn(value, str(raised.exception))

    def test_a_timeout_and_a_connection_failure_name_the_call_and_close_the_connection(self) -> None:
        for failure in (TimeoutError("slow"), ConnectionRefusedError("refused"), http.client.RemoteDisconnected("gone")):
            with self.subTest(type(failure).__name__):
                client = self.api(failure=failure)
                with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
                    client.request("GET", "/workspaces")
                self.assertIn("GET /workspaces", str(raised.exception))
                self.assertTrue(client.made[0].closed)

    def test_a_reply_that_is_not_a_json_object_is_refused(self) -> None:
        for text in ("[]", "not json", ""):
            with self.subTest(text=text), self.assertRaises(MODULE_UNDER_TEST.ApiError):
                self.api(text=text).request("GET", "/workspaces")


class StrictReplyTest(unittest.TestCase):
    """A reply counts only when it came whole and says one thing (class rules A9, A10): the chunks end with the empty line after the last one, no header line
    is hidden from the HTTP library's view of the framing, and an object that names one key twice is no answer."""

    def call(self, reply: bytes, method: str = "GET") -> Any:
        base = local_server(self, lambda sock: sock.sendall(reply))
        return MODULE_UNDER_TEST.HttpApi(base, lambda: "t", timeout_seconds=2).request(method, "/connections/" + WORKSPACE)

    def refused(self, reply: bytes) -> None:
        with self.assertRaises(MODULE_UNDER_TEST.ApiError) as raised:
            self.call(reply)
        self.assertNotIsInstance(raised.exception, MODULE_UNDER_TEST.NotFound, "a reply that is not whole proves no absence")

    def test_a_chunked_404_cut_after_its_last_chunk_is_no_proof_of_absence(self) -> None:
        self.refused(b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nnot found\r\n0\r\n")
        self.refused(b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nnot found\r\n0\r\nX-Trailer: 1\r\n")

    def test_a_chunk_size_line_of_another_form_than_hex_digits_is_refused(self) -> None:
        for size in (b"0x9", b" 9", b"+9", b"9_"):
            with self.subTest(size=size):
                self.refused(b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n" + size + b"\r\nnot found\r\n0\r\n\r\n")

    def test_a_framing_header_hidden_behind_a_line_that_is_no_header_or_folded_into_another_header_is_refused(self) -> None:
        cases = {
            "after a line with no colon": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nnot a header\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "after a name with a space": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nX Y: 1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "folded into another header": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nX-A: 1\r\n Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "a space before the colon": b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nTransfer-Encoding : chunked\r\n\r\n0\r\n\r\n",
        }
        for name, reply in cases.items():
            with self.subTest(case=name):
                self.refused(reply)

    def test_control_a_whole_chunked_404_with_an_extension_and_a_trailer_is_not_found(self) -> None:
        with self.assertRaises(MODULE_UNDER_TEST.NotFound):
            self.call(b"HTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n9;a=b\r\nnot found\r\n0\r\nX-Trailer: 1\r\n\r\n")

    def test_an_object_that_names_a_key_twice_or_holds_a_number_that_json_does_not_have_is_no_answer(self) -> None:
        for body in (b'{"status": "inactive", "status": "active"}', b'{"a": {"b": 1, "b": 2}}', b'{"a": NaN}', b'{"a": Infinity}'):
            with self.subTest(body=body):
                reply = b"HTTP/1.1 200 OK\r\nContent-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
                with self.assertRaises(MODULE_UNDER_TEST.ApiError):
                    self.call(reply)


class ReadOfOneIdTest(unittest.TestCase):
    """From the round 15 plants (lead rule C10 a): a read by ID or by job number counts only when its answer is the object of that ID or number."""

    def test_a_read_that_answers_for_another_object_stops_the_run(self) -> None:
        module = MODULE_UNDER_TEST
        asked, other = "22222222-2222-2222-2222-222222222221", "22222222-2222-2222-2222-222222222222"
        destination = served(
            "destinations", {"destinationId": asked, "name": "s", "workspaceId": WORKSPACE, "definitionId": DESTINATION_DEFINITION_ID, "configuration": {}}
        )
        self.assertEqual(destination, module.parse_read(destination, "destination", asked), "control: the asked object")
        with self.assertRaises(module.Stopped):
            module.parse_read(destination | {"destinationId": other}, "destination", asked)
        job = {"jobId": 7, "status": "succeeded", "connectionId": asked, "jobType": "sync", "startTime": "t"}
        self.assertEqual(job, module.parse_job(job, 7), "control: the asked job")
        with self.assertRaises(module.Stopped):
            module.parse_job(job, 8)

    def test_the_client_secret_needs_strict_base64_and_a_value_in_each_field(self) -> None:
        module = MODULE_UNDER_TEST

        def reply(identifier: str, key: str) -> str:
            return json.dumps(auth_secret({module.ID_FIELD: identifier, module.KEY_FIELD: key}))

        value = base64.b64encode(b"synthetic-value").decode()
        self.assertEqual(("synthetic-value", "synthetic-value"), module.parse_client_secret(reply(value, value), "airbyte"), "control: two values")
        with self.assertRaises(module.Stopped):
            module.parse_client_secret(reply(value, value), "another")
        for label, identifier, key in (("a letter outside base64", value[:4] + "!" + value[4:], value), ("an empty field", value, "")):
            with self.subTest(label), self.assertRaises(module.Stopped):
                module.parse_client_secret(reply(identifier, key), "airbyte")

    def test_a_type_error_inside_a_parser_is_the_fixed_notice(self) -> None:
        """Lead rule C10 (a): every parse error, a ``TypeError`` included, becomes the fixed notice and never leaves the parser as itself."""
        module = MODULE_UNDER_TEST
        for output in (json.dumps(auth_secret([])), json.dumps(auth_secret({module.ID_FIELD: 7, module.KEY_FIELD: 7})), json.dumps([])):  # type: ignore[arg-type]
            with self.subTest(output), self.assertRaises(module.Stopped) as caught:
                module.parse_client_secret(output, "airbyte")
            self.assertIn(module.NOTICE.format(what=module.FOUND["unread"]), str(caught.exception))


class ClosedSchemaTest(StopsTest):
    """Lead rule C10 (a), closed schemas (round 16): each reply is read only in the field set of its kind, the properties of its schema in Airbyte's public
    API (airbyte-platform commit d5a0048, airbyte-api/server-api/src/main/openapi/api_sdk.yaml). A page holds ``data``, ``next`` and may hold ``previous``;
    a definitions reply holds ``data`` alone; an item holds only its schema's properties. An unknown or extra field, an error beside a page included, is
    a reply that is not whole, so the run stops before any write that would follow from it. After the last create, every listed connection is read by
    its own ID, must be the same record as its row, and the reads decide the join check.

    Failure modes: a page whose error field says the list is incomplete is read as an empty list, so a second source is created; an item with a field of
    another kind is taken as its kind; a late connection whose list row hides that it joins the project's source or destination passes the recount."""

    def rows(self, kind: str) -> dict[str, Any]:
        api = made()
        return {"source": api.only("sources"), "destination": api.only("destinations"), "connection": api.only("connections")}[kind]

    def test_a_page_with_an_error_field_stops_the_run_before_any_create(self) -> None:
        for kind in ("workspaces", "sources", "destinations", "connections"):
            with self.subTest(kind):
                api = made()
                api.objects["connections"].clear()
                real = api.read

                def erring(parts: list[str], offset: int, query: dict[str, list[str]], kind: str = kind, real: Any = real) -> dict[str, Any]:
                    page: dict[str, Any] = real(parts, offset, query)
                    return page | {"data": [], "next": "", "error": {"message": "synthetic incomplete list"}} if parts == [kind] else page

                api.read = erring  # type: ignore[method-assign]
                with self.assertRaises(MODULE_UNDER_TEST.Stopped):
                    apply(api)
                self.assertEqual([], api.writes)
                self.assertEqual(1, len(api.objects["sources"]))

    def test_a_page_is_whole_only_in_its_own_envelope(self) -> None:
        module = MODULE_UNDER_TEST
        row = self.rows("source")
        self.assertEqual([row], module.parse_page({"data": [row], "next": "more"}, "source"), "control: data and next")
        self.assertEqual([row], module.parse_page({"data": [row], "next": "more", "previous": "back"}, "source"), "control: with its previous")
        self.assertEqual([], module.parse_page({"data": [], "next": ""}, "source"), "control: the empty page that ends the list")
        for label, page in (
            ("an error beside the page", {"data": [row], "next": "more", "error": {"message": "m"}}),
            ("an error beside the empty page", {"data": [], "next": "", "error": {"message": "m"}}),
            ("an unknown field", {"data": [row], "next": "more", "synthetic": 1}),
            ("a previous that is not text", {"data": [row], "next": "more", "previous": None}),
        ):
            with self.subTest(label), self.assertRaises(module.Stopped):
                module.parse_page(page, "source")

    def test_each_item_is_whole_only_in_its_schemas_properties(self) -> None:
        module = MODULE_UNDER_TEST
        job = {"jobId": 7, "status": "succeeded", "connectionId": WORKSPACE, "jobType": "sync", "startTime": "t"}
        workspace = workspace_row(WORKSPACE)
        allowed: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
            "source": (self.rows("source"), {"resourceAllocation": {}}),
            "destination": (self.rows("destination"), {"resourceAllocation": {}}),
            "connection": (self.rows("connection"), {"prefix": "", "statusReason": "", "nonBreakingSchemaUpdatesBehavior": "ignore"}),
            "job": (job, {"bytesSynced": 0, "rowsSynced": 0, "duration": "PT1S", "lastUpdatedAt": "t"}),
            "workspace": (workspace, {}),
        }
        for kind, (item, optional) in allowed.items():
            with self.subTest(kind):
                self.assertEqual([item | optional], module.parse_page({"data": [item | optional], "next": "more"}, kind), "control: its own fields")
                extras: tuple[dict[str, Any], ...] = (
                    {"synthetic": 1},
                    {"error": {"message": "m"}},
                    {"configurations" if kind != "connection" else "configuration": {}},
                )
                for extra in extras:
                    with self.subTest(kind=kind, extra=sorted(extra)), self.assertRaises(module.Stopped):
                        module.parse_page({"data": [item | extra], "next": "more"}, kind)
        definition = {"id": SOURCE_DEFINITION_ID, "name": "S3", "dockerRepository": "airbyte/source-s3", "dockerImageTag": "4.17.1"}
        self.assertEqual([definition], module.parse_definitions({"data": [definition]}, "source"), "control: a definition")
        self.assertEqual(
            [definition | {"documentationUrl": "u"}], module.parse_definitions({"data": [definition | {"documentationUrl": "u"}]}, "source"), "control"
        )
        for label, reply in (
            ("an unknown field in a definition", {"data": [definition | {"synthetic": 1}]}),
            ("an error beside the definitions", {"data": [definition], "error": {"message": "m"}}),
            ("a previous beside the definitions", {"data": [definition], "previous": ""}),
        ):
            with self.subTest(label), self.assertRaises(module.Stopped):
                module.parse_definitions(reply, "source")

    def test_a_read_a_job_and_a_written_reply_with_an_unknown_field_are_not_whole(self) -> None:
        module = MODULE_UNDER_TEST
        destination = self.rows("destination")
        identifier = destination["destinationId"]
        job = {"jobId": 7, "status": "succeeded", "connectionId": WORKSPACE, "jobType": "sync", "startTime": "t"}
        self.assertEqual(destination, module.parse_read(destination, "destination", identifier), "control: a whole read")
        self.assertEqual(job, module.parse_job(job, 7), "control: a whole job")
        self.assertEqual(destination, module.parse_written(destination, "destination"), "control: a whole create reply")
        refused: tuple[tuple[str, Callable[[], Any]], ...] = (
            ("a read", lambda: module.parse_read(destination | {"synthetic": 1}, "destination", identifier)),
            ("a read with an error beside it", lambda: module.parse_read(destination | {"error": {}}, "destination", identifier)),
            ("a job", lambda: module.parse_job(job | {"synthetic": 1}, 7)),
            ("a create reply", lambda: module.parse_written(destination | {"synthetic": 1}, "destination")),
        )
        for label, call in refused:
            with self.subTest(label), self.assertRaises(module.ApiError):
                call()

    def test_a_create_whose_reply_holds_an_unknown_field_stops_at_that_create(self) -> None:
        api = FakeAirbyte()
        real = api.write

        def added(method: str, parts: list[str], body: dict[str, Any], real: Any = real) -> dict[str, Any]:
            return dict(real(method, parts, body)) | ({"synthetic": 1} if parts == ["sources"] else {})

        api.write = added  # type: ignore[method-assign]
        self.stopped(api, at_create=True)
        self.assertEqual(["POST /sources"], api.writes)

    def test_the_token_reply_is_whole_only_in_its_own_fields(self) -> None:
        module = MODULE_UNDER_TEST
        self.assertEqual("abc", module.parse_token(token_reply("abc")), "control: its documented fields")
        for reply in (token_reply("abc") | {"synthetic": 1}, token_reply("abc") | {"error": "m"}, {"access_token": "abc"}):
            with self.subTest(sorted(reply)), self.assertRaises(module.ApiError):
                module.parse_token(reply)

    def test_the_recount_reads_every_listed_connection_by_id_and_joins_by_the_reads(self) -> None:
        """Sol's round 16 probe: a connection that appears late, whose list row names other actors and whose read joins the project's source."""
        api = FakeAirbyte()
        apply(api)
        existing = copy.deepcopy(api.only("connections"))
        api.objects["connections"].clear()
        api.writes.clear()
        api.calls.clear()
        extra = api.new_id()
        real = api.listing

        def late(kind: str, offset: int, query: dict[str, list[str]], real: Any = real) -> dict[str, Any]:
            page: dict[str, Any] = real(kind, offset, query)
            if kind != "connections":
                return page
            if not api.writes:
                return {"data": [], "next": ""}
            hidden = {"sourceId": "55555555-5555-5555-5555-555555555555", "destinationId": "66666666-6666-6666-6666-666666666666"}
            return page | {"data": [row | hidden if row["connectionId"] == extra else row for row in page["data"]]}

        api.listing = late  # type: ignore[method-assign]
        api.objects["connections"][extra] = existing | {"connectionId": extra, "name": "synthetic-adjacent-copy"}
        message = self.stopped(api, at_create=True)
        self.assertIn("connection", message)
        self.assertEqual(["POST /connections"], api.writes)
        self.assertIn(f"GET /connections/{extra}", api.calls)

    def test_control_the_recount_reads_each_listed_connection_and_passes_one_that_joins_nothing(self) -> None:
        api = FakeAirbyte()
        apply(api)
        other = api.new_id()
        api.objects["connections"][other] = copy.deepcopy(api.only("connections")) | {
            "connectionId": other,
            "name": "synthetic-other",
            "sourceId": "55555555-5555-5555-5555-555555555555",
            "destinationId": "66666666-6666-6666-6666-666666666666",
        }
        project = next(identifier for identifier in api.objects["connections"] if identifier != other)
        api.objects["connections"].pop(project)
        api.writes.clear()
        api.calls.clear()
        apply(api)
        self.assertEqual(["POST /connections"], api.writes)
        self.assertIn(f"GET /connections/{other}", api.calls)

    def test_a_listed_connection_that_joins_nothing_and_whose_row_differs_from_its_read_stops_the_recount(self) -> None:
        """From the round 16 plants: the row and the read of each listed connection must be the same record even when neither joins the project, so a
        row whose name differs from the read of its ID stops the run after the create."""
        for changed in (False, True):
            with self.subTest(changed=changed):
                api = FakeAirbyte()
                apply(api)
                other = api.new_id()
                api.objects["connections"][other] = copy.deepcopy(api.only("connections")) | {
                    "connectionId": other,
                    "name": "synthetic-other",
                    "sourceId": "55555555-5555-5555-5555-555555555555",
                    "destinationId": "66666666-6666-6666-6666-666666666666",
                }
                project = next(identifier for identifier in api.objects["connections"] if identifier != other)
                api.objects["connections"].pop(project)
                api.writes.clear()
                api.calls.clear()
                real = api.listing

                def renamed(
                    kind: str, offset: int, query: dict[str, list[str]], api: FakeAirbyte = api, other: str = other, changed: bool = changed, real: Any = real
                ) -> Any:
                    answer = copy.deepcopy(real(kind, offset, query))
                    for row in answer["data"] if kind == "connections" and changed and api.writes else []:
                        if row["connectionId"] == other:
                            row["name"] = "synthetic-renamed-connection"
                    return answer

                api.listing = renamed  # type: ignore[method-assign]
                if changed:
                    self.assertIn("connection", self.stopped(api, at_create=True))
                else:
                    apply(api)
                self.assertEqual(["POST /connections"], api.writes)
                self.assertIn(f"GET /connections/{other}", api.calls)


class SetupReplyRound17Test(StopsTest):
    """Slice 4b round 17 (Sol's findings H2, H3 and M2 on 2d24b4ed): a reply with a part that it does not have stops the run before any create, and no
    recounted object is taken from its list row alone.

    Failure modes: a Kubernetes secret that holds an error beside its data, or a token reply with a token type of another type, lets the three creates
    run; a source that the first list left out shows in the last list under another name while its read holds a name of the earlier record load, and the
    run reports success without reading it; an error inside a connection's schedule, or a prefix that the deploy does not send, passes a rerun."""

    def entry(self, defect: str) -> tuple[FakeAirbyte, mock.Mock]:
        """The module's own entry over a stand-in of Ansible, kubectl and the HTTP exchange, with one defect in a reply of the sign-in."""
        target = MODULE_UNDER_TEST
        api = FakeAirbyte()
        encoded = base64.b64encode(b"synthetic-value").decode()
        secret: dict[str, Any] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": target.AUTH_OBJECT, "namespace": "airbyte"},
            "type": "Opaque",
            "data": {target.ID_FIELD: encoded, target.KEY_FIELD: encoded},
        }
        token: dict[str, Any] = {"access_token": "synthetic-token", "token_type": "Bearer", "expires_in": 600}
        if defect == "secret":
            secret["error"] = {"message": "synthetic"}
        elif defect == "token":
            token["token_type"] = []
        module = mock.Mock(
            params={
                "operation": "apply",
                "document": document(),
                "secrets_directory": "/synthetic",
                "base_url": "http://127.0.0.1:8000/api/public/v1",
                "namespace": "airbyte",
                "kubectl": ["synthetic-kubectl"],
                "timeout_seconds": 5,
                "run_seconds": 30,
            }
        )
        module.run_command.return_value = (0, json.dumps(secret), "")

        def exchange(_client: Any, method: str, path: str, body: dict[str, Any] | None) -> tuple[int, str]:
            return 200, json.dumps(token if path == "/applications/token" else api.request(method, path, body))

        with (
            mock.patch.object(target, "AnsibleModule", return_value=module),
            mock.patch.object(target, "read_key_files", return_value=KEYS),
            mock.patch.object(target.HttpApi, "exchange", autospec=True, side_effect=exchange),
        ):
            target.main()
        return api, module

    def test_control_the_entry_with_whole_replies_creates_the_three_objects(self) -> None:
        api, module = self.entry("none")
        module.fail_json.assert_not_called()
        self.assertEqual(["POST /sources", "POST /destinations", "POST /connections"], api.writes)

    def test_a_secret_or_token_reply_that_is_not_whole_creates_nothing(self) -> None:
        for defect in ("secret", "token"):
            with self.subTest(defect=defect):
                api, module = self.entry(defect)
                self.assertEqual([], api.writes)
                module.fail_json.assert_called_once()

    def test_the_recount_reads_a_source_that_only_the_last_list_shows(self) -> None:
        class LateSource(FakeAirbyte):
            extra = ""

            def listing(self, kind: str, offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
                page = super().listing(kind, offset, query)
                if kind != "sources" or not self.extra or offset != 0:
                    return page
                data = [
                    row | {"name": "synthetic-other"} if row["sourceId"] == self.extra else row
                    for row in page["data"]
                    if row["sourceId"] != self.extra or self.writes
                ]
                return page | {"data": data}

        api = LateSource()
        apply(api)
        api.writes.clear()
        api.calls.clear()
        previous = copy.deepcopy(api.only("sources"))
        api.objects["connections"].clear()
        api.extra = api.new_id()
        api.objects["sources"][api.extra] = previous | {"sourceId": api.extra, "name": EARLIER["sources"][0]}
        self.stopped(api, at_create=True)
        self.assertIn(f"GET /sources/{api.extra}", api.calls)

    def test_an_error_in_a_connections_schedule_or_a_prefix_that_the_deploy_does_not_send_stops_a_rerun(self) -> None:
        changes: tuple[tuple[str, Callable[[FakeAirbyte], None]], ...] = (
            ("an error in the schedule", lambda api: api.only("connections")["schedule"].__setitem__("error", {"message": "synthetic"})),
            ("another prefix", lambda api: api.only("connections").__setitem__("prefix", "synthetic-other-prefix")),
        )
        for label, change in changes:
            with self.subTest(label):
                api = made()
                change(api)
                self.stopped(api)

    def test_a_setting_that_the_deploy_does_not_send_stops_a_rerun_unless_it_is_the_servers_own_default(self) -> None:
        tag = {"tagId": WORKSPACE, "workspaceId": WORKSPACE, "name": "n", "color": "c"}
        mapper = {"type": "hashing", "mapperConfiguration": {"targetField": "synthetic"}}

        def stream(name: str, value: Any) -> Callable[[FakeAirbyte], None]:
            return lambda api: api.only("connections")["configurations"]["streams"][0].__setitem__(name, value)

        def connection(name: str, value: Any) -> Callable[[FakeAirbyte], None]:
            return lambda api: api.only("connections").__setitem__(name, value)

        changes: tuple[tuple[str, Callable[[FakeAirbyte], None]], ...] = (
            ("another namespace format", connection("namespaceFormat", "synthetic_${SOURCE_NAMESPACE}")),
            ("schema changes taken by themselves", connection("nonBreakingSchemaUpdatesBehavior", "propagate_fully")),
            ("a tag", connection("tags", [tag])),
            ("a status reason", connection("statusReason", "synthetic")),
            ("a stream's namespace", stream("namespace", "synthetic")),
            ("a stream's mapper", stream("mappers", [mapper])),
            ("a selected field", stream("selectedFields", [{"fieldPath": ["synthetic"]}])),
            ("another destination name of a stream", stream("destinationObjectName", "synthetic")),
            ("a second stream", lambda api: api.only("connections")["configurations"]["streams"].append({"name": "synthetic"})),
            ("resource settings of the source", lambda api: api.only("sources").__setitem__("resourceAllocation", {"default": {"cpu_limit": "1"}})),
            ("resource settings of the destination", lambda api: api.only("destinations").__setitem__("resourceAllocation", {"jobSpecific": []})),
        )
        for label, change in changes:
            with self.subTest(label):
                api = made()
                change(api)
                self.stopped(api)
        control = made()
        stream("destinationObjectName", control.only("connections")["configurations"]["streams"][0]["name"])(control)
        connection("namespaceFormat", "")(control)
        self.assertEqual([], apply(control), "control: the server's own values")

    def test_an_ended_job_whose_list_row_and_read_differ_stops_a_rerun(self) -> None:
        api = made()
        number = api.add_job(api.only("connections")["connectionId"], "succeeded")
        self.assertEqual([], apply(api), "control: the row and the read agree")
        api.job_reads[number] = "failed"
        self.stopped(api)


class OddPageAirbyte(FakeAirbyte):
    """An Airbyte whose first page of one kind's list differs on one read of that list: ``when`` counts the reads of the list from 1."""

    def __init__(self) -> None:
        super().__init__()
        self.odd: tuple[str, int, Callable[[list[Any]], list[Any]]] | None = None
        self.listed = 0

    def listing(self, kind: str, offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
        page = super().listing(kind, offset, query)
        if self.odd is None or kind != self.odd[0] or offset != 0:
            return page
        self.listed += 1
        if self.listed != self.odd[1]:
            return page
        data = self.odd[2](page["data"])
        return {"data": data, "next": "more" if data else ""}


class AbsenceTwiceTest(StopsTest):
    """Slice 4b round 18 (H2): before any create, two whole reads of the sources, destinations and connections must agree (lead rule C10 c).

    Failure modes: one stale empty page makes the run take a source, a destination or a connection that is there for absent and create a second one; a
    second read that shows something else than the first is ignored."""

    def without_connection(self) -> OddPageAirbyte:
        """The objects as the deploy made them, with the connection removed by hand: the next run creates the connection alone."""
        api = OddPageAirbyte()
        apply(api)
        api.objects["connections"].clear()
        api.writes.clear()
        api.calls.clear()
        return api

    def with_another_source(self) -> tuple[OddPageAirbyte, str]:
        """As ``without_connection``, with one more source of another name, which joins nothing."""
        api = self.without_connection()
        other = "00000000-0000-0000-0000-000000000999"
        api.objects["sources"][other] = api.only("sources") | {"sourceId": other, "name": "synthetic-other"}
        return api, other

    def stopped_between_reads(self, api: OddPageAirbyte) -> None:
        self.assertIn(MODULE_UNDER_TEST.FOUND["changed"], self.stopped(api))

    def test_one_stale_empty_page_of_an_object_that_is_there_creates_nothing(self) -> None:
        for kind, when in (("sources", 1), ("sources", 2), ("destinations", 1), ("destinations", 2)):
            with self.subTest(kind=kind, read=when):
                api = self.without_connection()
                api.odd = (kind, when, lambda rows: [])
                self.stopped_between_reads(api)
                self.assertEqual((1, 1, 0), tuple(len(api.objects[name]) for name in ("sources", "destinations", "connections")))

    def test_one_stale_empty_page_of_the_connection_that_is_there_creates_no_second_connection(self) -> None:
        api = OddPageAirbyte()
        apply(api)
        api.writes.clear()
        api.odd = ("connections", 1, lambda rows: [])
        self.stopped_between_reads(api)
        self.assertEqual(1, len(api.objects["connections"]))

    def test_a_second_read_that_shows_one_more_object_stops_before_any_create(self) -> None:
        api, other = self.with_another_source()
        api.odd = ("sources", 1, lambda rows: [row for row in rows if row["sourceId"] != other])
        self.stopped_between_reads(api)

    def test_a_record_that_changes_between_the_two_reads_stops_before_any_create(self) -> None:
        api, other = self.with_another_source()

        def renamed(rows: list[Any]) -> list[Any]:
            api.objects["sources"][other]["name"] = "synthetic-renamed"
            return [row | {"name": "synthetic-renamed"} if row["sourceId"] == other else row for row in rows]

        api.odd = ("sources", 2, renamed)
        self.stopped_between_reads(api)

    def test_a_second_read_that_fails_stops_with_the_fixed_notice_before_any_create(self) -> None:
        api = self.without_connection()

        def cut(_rows: list[Any]) -> list[Any]:
            raise MODULE_UNDER_TEST.ApiError("GET /sources answered a reply that did not come whole")

        api.odd = ("sources", 2, cut)
        self.assertIn(MODULE_UNDER_TEST.FOUND["unread"], self.stopped(api))

    def test_control_a_second_read_in_another_order_is_the_same_read(self) -> None:
        api, _ = self.with_another_source()
        api.odd = ("sources", 2, lambda rows: rows[::-1])
        self.assertEqual(["connection"], apply(api))

    def test_control_two_reads_that_agree_create_only_what_is_missing(self) -> None:
        api = self.without_connection()
        self.assertEqual(["connection"], apply(api))
        self.assertEqual(["POST /connections"], api.writes)
        before = api.calls[: api.calls.index("POST /connections")]
        for kind in ("sources", "destinations", "connections"):
            self.assertEqual(2, sum(call.startswith(f"GET /{kind}?") and call.endswith("offset=0") for call in before), kind)


if __name__ == "__main__":
    unittest.main()

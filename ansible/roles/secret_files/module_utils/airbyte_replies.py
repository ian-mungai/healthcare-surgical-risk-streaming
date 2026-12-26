"""The declarations of the replies of Airbyte's public API that two readers take (lead rule C11): the deploy's connection step
(``ansible/roles/airbyte/library/airbyte_connection.py``) and the raw copy's client (``scripts/ingestion/airbyte_api.py``). Each reply kind is declared once,
here, from the schemas of Airbyte's public API (airbyte-platform commit d5a0048, airbyte-api/server-api/src/main/openapi/api_sdk.yaml). A field is optional
only where its schema does not require it.

The module imports no validator: ``declarations`` builds the declarations from the shared strict validator that its caller passes (``reply_schema``: the
connection step's ``ansible.module_utils.reply_schema``, and the same file loaded by its path in the code location, where no Ansible is installed). It uses
only the standard library and runs on the host's Python.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

# A job in any other status, ``incomplete`` (which Airbyte tries again) included, has not ended. A status that a later release adds is not declared, so it is
# a reply that is not whole.
ENDED_JOB_STATUSES = ("succeeded", "failed", "cancelled")
# The form of a bearer token (RFC 6750, b64token).
BEARER_PATTERN = r"[A-Za-z0-9\-._~+/]+=*"


def declarations(schema: Any) -> SimpleNamespace:
    """The declarations built from ``schema``, the shared validator module: ``uuid``, ``items`` (each object kind), ``paged`` (the kinds that a list call
    pages) and ``replies`` (every reply kind by its name)."""
    Boolean, Choice, Foreign, Integer, ListOf, Record, Text = (
        schema.Boolean,
        schema.Choice,
        schema.Foreign,
        schema.Integer,
        schema.ListOf,
        schema.Record,
        schema.Text,
    )
    UUID = Text(pattern=r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
    RESOURCE_REQUIREMENTS = Record(
        optional={f"{name}_{kind}": Text() for name in ("cpu", "memory", "ephemeral_storage") for kind in ("request", "limit")},
    )
    RESOURCE_JOB_TYPES = ("get_spec", "check_connection", "discover_schema", "sync", "reset_connection", "connection_updater", "replicate")
    ALLOCATION = Record(
        optional={
            "default": RESOURCE_REQUIREMENTS,
            "jobSpecific": ListOf(Record(required={"jobType": Choice(RESOURCE_JOB_TYPES), "resourceRequirements": RESOURCE_REQUIREMENTS})),
        }
    )
    NOTIFICATION = Record(
        optional={"email": Record(optional={"enabled": Boolean()}), "webhook": Record(optional={"enabled": Boolean(), "url": Text()})},
    )
    NOTIFICATION_EVENTS = ("failure", "success", "connectionUpdate", "connectionUpdateActionRequired", "syncDisabled", "syncDisabledWarning")
    SYNC_MODES = (
        "full_refresh_overwrite",
        "full_refresh_overwrite_deduped",
        "full_refresh_append",
        "full_refresh_update",
        "full_refresh_soft_delete",
        "incremental_append",
        "incremental_deduped_history",
        "incremental_update",
        "incremental_soft_delete",
    )
    MAPPER_TYPES = ("hashing", "field-renaming", "row-filtering", "encryption", "field-filtering")
    STREAM = Record(
        required={"name": Text(nonempty=True)},
        optional={
            "namespace": Text(),
            "syncMode": Choice(SYNC_MODES),
            "cursorField": ListOf(Text()),
            "primaryKey": ListOf(ListOf(Text())),
            "includeFiles": Boolean(),
            "destinationObjectName": Text(),
            "selectedFields": ListOf(Record(optional={"fieldPath": ListOf(Text())})),
            "mappers": ListOf(Record(required={"type": Choice(MAPPER_TYPES), "mapperConfiguration": Foreign()}, optional={"id": UUID})),
        },
    )
    DEFINITION = Record(required={"id": UUID, "name": Text(), "dockerRepository": Text(), "dockerImageTag": Text()}, optional={"documentationUrl": Text()})

    def actor_declaration(kind: str) -> Any:
        """A source or destination (SourceResponse, DestinationResponse). Its configuration is shaped by the connector's own spec; the raw connection's own is
        then held to exactly what the deploy sends (``configured``)."""
        return Record(
            required={
                f"{kind}Id": UUID,
                "name": Text(),
                f"{kind}Type": Text(),
                "definitionId": UUID,
                "workspaceId": UUID,
                "configuration": Foreign(),
                "createdAt": Integer(),
            },
            optional={"resourceAllocation": ALLOCATION},
        )

    ITEMS: dict[str, Any] = {
        "workspace": Record(
            required={
                "workspaceId": UUID,
                "name": Text(),
                "dataResidency": Text(),
                "notifications": Record(optional=dict.fromkeys(NOTIFICATION_EVENTS, NOTIFICATION)),
            }
        ),
        "source_definition": DEFINITION,
        "destination_definition": DEFINITION,
        "source": actor_declaration("source"),
        "destination": actor_declaration("destination"),
        "connection": Record(
            required={
                "connectionId": UUID,
                "name": Text(),
                "sourceId": UUID,
                "destinationId": UUID,
                "workspaceId": UUID,
                "status": Choice(("active", "inactive", "deprecated", "locked")),
                "schedule": Record(required={"scheduleType": Choice(("manual", "cron", "basic"))}, optional={"cronExpression": Text(), "basicTiming": Text()}),
                "configurations": Record(optional={"streams": ListOf(STREAM)}),
                "createdAt": Integer(),
                "tags": ListOf(Record(required={"tagId": UUID, "workspaceId": UUID, "name": Text(), "color": Text()})),
            },
            optional={
                "nonBreakingSchemaUpdatesBehavior": Choice(("ignore", "disable_connection", "propagate_columns", "propagate_fully")),
                "notifySchemaChanges": Boolean(),
                "namespaceDefinition": Choice(("source", "destination", "custom_format")),
                "namespaceFormat": Text(),
                "prefix": Text(),
                "statusReason": Text(),
            },
        ),
        "job": Record(
            required={
                "jobId": Integer(minimum=0),
                "status": Choice(("pending", "queued", "running", "incomplete", *ENDED_JOB_STATUSES)),
                "jobType": Choice(("sync", "reset", "refresh", "clear")),
                "startTime": Text(),
                "connectionId": UUID,
            },
            optional={"lastUpdatedAt": Text(), "duration": Text(), "bytesSynced": Integer(), "rowsSynced": Integer()},
        ),
    }
    PAGED = ("workspace", "source", "destination", "connection", "job")
    replies: dict[str, Any] = {
        "airbyte.token": Record(required={"access_token": Text(pattern=BEARER_PATTERN), "token_type": Choice(("Bearer",)), "expires_in": Integer(minimum=1)}),
        **{f"airbyte.{kind}s_page": Record(required={"data": ListOf(ITEMS[kind]), "next": Text()}, optional={"previous": Text()}) for kind in PAGED},
        # A definitions list is not paged: Airbyte leaves out a null next (serialization-inclusion: NON_ABSENT).
        **{f"airbyte.{kind}_definitions": Record(required={"data": ListOf(DEFINITION)}) for kind in ("source", "destination")},
        **{f"airbyte.{kind}": declaration for kind, declaration in ITEMS.items()},
    }
    return SimpleNamespace(uuid=UUID, items=ITEMS, paged=PAGED, replies=replies)

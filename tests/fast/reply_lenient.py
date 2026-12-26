"""What each reply of the setup step may leave out or leave empty, written out here apart from the declarations (lead rule C11).

``test_reply_declarations`` mutates each reply by these lists, not by the declaration that it checks: a field that is not listed in ``optional`` is removed,
a text that is not listed in ``empty`` is set to the empty text, and a key that is listed in ``keys`` is removed, and each such reply must be refused. So a
declaration that makes a field optional, takes an empty text or drops a needed key fails there until its line is added here.

A path names a field by the declaration's own names: ``[]`` after a list, ``.*`` for the values of a table. An XML reply's root is the empty path.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Lenient:
    optional: frozenset[str] = frozenset()
    empty: frozenset[str] = frozenset()
    keys: Mapping[str, tuple[str, ...]] = field(default_factory=dict)


# Nothing may be left out or left empty.
STRICT = Lenient()


def paths(prefix: str, names: str) -> set[str]:
    return {prefix + name for name in names.split()}


def reply(*parts: tuple[set[str], set[str]]) -> Lenient:
    """The lenient fields of a reply from the (optional, empty) pairs of its parts."""
    return Lenient(frozenset().union(*(part[0] for part in parts)), frozenset().union(*(part[1] for part in parts)))


def fields(optional: str = "", empty: str = "", prefix: str = "") -> tuple[set[str], set[str]]:
    return paths(prefix, optional), paths(prefix, empty)


def under(prefix: str, *parts: tuple[set[str], set[str]]) -> tuple[set[str], set[str]]:
    return {prefix + path for part in parts for path in part[0]}, {prefix + path for part in parts for path in part[1]}


def together(*parts: tuple[set[str], set[str]]) -> tuple[set[str], set[str]]:
    return under("", *parts)


RESOURCE_FIELDS = "cpu_limit cpu_request ephemeral_storage_limit ephemeral_storage_request memory_limit memory_request"
RESOURCES = together(
    fields("resourceAllocation resourceAllocation.default resourceAllocation.jobSpecific"),
    fields(RESOURCE_FIELDS, RESOURCE_FIELDS, "resourceAllocation.default."),
    fields(RESOURCE_FIELDS, RESOURCE_FIELDS, "resourceAllocation.jobSpecific[].resourceRequirements."),
)
EVENTS = ["failure", "success", "connectionUpdate", "connectionUpdateActionRequired", "syncDisabled", "syncDisabledWarning"]
NOTIFICATIONS = together(
    *(
        together(
            fields(f"notifications.{event}"),
            fields("email email.enabled webhook webhook.enabled webhook.url", "webhook.url", f"notifications.{event}."),
        )
        for event in EVENTS
    )
)
WORKSPACE = together(NOTIFICATIONS, fields(empty="name dataResidency"))
SOURCE = together(RESOURCES, fields(empty="name sourceType"))
DESTINATION = together(RESOURCES, fields(empty="name destinationType"))
CONNECTION = together(
    fields("namespaceDefinition namespaceFormat nonBreakingSchemaUpdatesBehavior notifySchemaChanges prefix statusReason", "name namespaceFormat prefix"),
    fields("schedule.basicTiming schedule.cronExpression", "schedule.basicTiming schedule.cronExpression statusReason tags[].color tags[].name"),
    fields("configurations.streams"),
    fields(
        "cursorField destinationObjectName includeFiles mappers mappers[].id namespace primaryKey selectedFields selectedFields[].fieldPath syncMode",
        "cursorField[] destinationObjectName namespace primaryKey[][] selectedFields[].fieldPath[]",
        "configurations.streams[].",
    ),
)
JOB = fields("bytesSynced duration lastUpdatedAt rowsSynced", "duration lastUpdatedAt startTime")
DEFINITION = fields("documentationUrl", "documentationUrl dockerImageTag dockerRepository name")
PAGE_ENDS = fields("previous", "next previous")

OWNER_REFERENCE = fields("blockOwnerDeletion controller", "apiVersion kind name uid", "ownerReferences[].")
SECRET_METADATA = together(
    OWNER_REFERENCE,
    fields("annotations creationTimestamp labels ownerReferences resourceVersion uid", "annotations.* creationTimestamp labels.* resourceVersion uid"),
)
OBJECT_METADATA = under(
    "metadata.",
    SECRET_METADATA,
    fields("deletionGracePeriodSeconds deletionTimestamp finalizers generateName generation selfLink"),
    fields(empty="deletionTimestamp finalizers[] generateName name selfLink"),
)
CONDITIONS = together(
    fields("status status.conditions"),
    fields("lastTransitionTime message reason", "lastTransitionTime message reason status type", "status.conditions[]."),
)
SELECTOR = together(fields("matchExpressions matchExpressions[].values matchLabels", "matchExpressions[].key matchExpressions[].values[] matchLabels.*"))
PEER = together(
    fields("ipBlock ipBlock.except namespaceSelector podSelector", "ipBlock.cidr ipBlock.except[]"),
    under("namespaceSelector.", SELECTOR),
    under("podSelector.", SELECTOR),
)
SPEC = under(
    "spec.",
    fields("egress ingress policyTypes"),
    under("podSelector.", SELECTOR),
    *(
        together(fields("to ports", prefix="egress[].") if side == "to" else fields("from ports", prefix="ingress[]."), under(prefix, PEER))
        for side, prefix in (("to", "egress[].to[]."), ("from", "ingress[].from[]."))
    ),
    fields("endPort port protocol", prefix="egress[].ports[]."),
    fields("endPort port protocol", prefix="ingress[].ports[]."),
)
NAMESPACE_ITEM = together(OBJECT_METADATA, CONDITIONS, fields("spec spec.finalizers status.phase", "spec.finalizers[]"))
POLICY_ITEM = together(OBJECT_METADATA, CONDITIONS, SPEC, fields(empty="metadata.namespace"))
LIST_METADATA = fields("continue remainingItemCount resourceVersion", "continue resourceVersion", "metadata.")

S3_CLIENT_FIELDS = "Bucket BucketName Code HostID Key Message Region RequestID Resource Server"
LENIENT: dict[str, Lenient] = {
    "airbyte.auth_secret": Lenient(
        frozenset(under("metadata.", SECRET_METADATA)[0] | {"immutable"}),
        frozenset(under("metadata.", SECRET_METADATA)[1] | {"data.*"}),
        {"data": ("instance-admin-client-id", "instance-admin-client-secret")},
    ),
    "airbyte.token": Lenient(),
    "airbyte.workspaces_page": reply(PAGE_ENDS, under("data[].", WORKSPACE)),
    "airbyte.sources_page": reply(PAGE_ENDS, under("data[].", SOURCE)),
    "airbyte.destinations_page": reply(PAGE_ENDS, under("data[].", DESTINATION)),
    "airbyte.connections_page": reply(PAGE_ENDS, under("data[].", CONNECTION)),
    "airbyte.jobs_page": reply(PAGE_ENDS, under("data[].", JOB)),
    "airbyte.source_definitions": reply(under("data[].", DEFINITION)),
    "airbyte.destination_definitions": reply(under("data[].", DEFINITION)),
    "airbyte.workspace": reply(WORKSPACE),
    "airbyte.source_definition": reply(DEFINITION),
    "airbyte.destination_definition": reply(DEFINITION),
    "airbyte.source": reply(SOURCE),
    "airbyte.destination": reply(DESTINATION),
    "airbyte.connection": reply(CONNECTION),
    "airbyte.job": reply(JOB),
    "aistor.user": reply(fields("authentication memberOf memberOf[].policies policyName", "authentication memberOf[].policies[] policyName updatedAt")),
    "aistor.policy": reply(fields("policyInfo.CreateDate policyInfo.UpdateDate userOrGroup", "policyInfo.CreateDate policyInfo.UpdateDate userOrGroup")),
    "aistor.policy_line": reply(fields(empty="policyInfo.PolicyName")),
    "aistor.group": reply(fields("groupPolicy members", "groupPolicy")),
    "aistor.error": reply(fields(empty="message cause.message", prefix="error."), fields(empty=S3_CLIENT_FIELDS, prefix="error.cause.error.")),
    "aistor.listing_row": reply(
        fields(
            "isDeleteMarker metadata storageClass tags url versionId versionIndex versionOrdinal",
            "etag key lastModified metadata.* storageClass tags.* url versionId",
        )
    ),
    "aistor.raw_user": reply(
        fields(
            "memberOf policyName userAuthInfo userAuthInfo.authServer userAuthInfo.authServerUserID",
            "policyName updatedAt userAuthInfo.authServer userAuthInfo.authServerUserID userAuthInfo.type",
        )
    ),
    "aistor.raw_error": reply(
        fields(
            "ActualObjectSize BucketName Key RangeRequested Region",
            "ActualObjectSize BucketName Code HostId Key Message RangeRequested Region RequestId Resource",
        )
    ),
    "aistor.location": Lenient(empty=frozenset({""})),
    "aistor.s3_error": reply(
        fields(
            "ActualObjectSize BucketName Key RangeRequested Region",
            "ActualObjectSize BucketName HostId Key Message RangeRequested Region RequestId Resource",
        )
    ),
    "aistor.policy_created": reply(fields(empty="policyInfo.PolicyName")),
    "aistor.user_added": reply(fields(empty="updatedAt")),
    "aistor.user_enabled": reply(fields(empty="updatedAt")),
    "aistor.policy_attached": Lenient(),
    "aistor.policy_holders": reply(fields("result.policyMappings")),
    "kubernetes.namespaces": reply(LIST_METADATA, under("items[].", NAMESPACE_ITEM)),
    "kubernetes.network_policies": reply(LIST_METADATA, under("items[].", POLICY_ITEM)),
    "kubernetes.network_policy": reply(POLICY_ITEM),
    "kubernetes.applied_policies": reply(LIST_METADATA, under("items[].", POLICY_ITEM), POLICY_ITEM),
    "k3s.secrets_status": Lenient(),
    "k3s.secrets_unconfigured": Lenient(),
}

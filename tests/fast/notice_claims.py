"""What a fixed notice of the AIStor account steps may not say: what the run wrote or did not write. Several places raise one text, some before the first
write of a run and some after many, so no text can know it."""

import re

CLAIM = re.compile(
    r"\b(nothing|unchanged|no (change|changes|write|writes|data))\b"
    r"|\b(run|step|deploy|it) ((has|had|did)( not|n't)? )?(already )?(change|changed|write|wrote|written|make|made|create|created|remove|removed)\b"
    r"|\b(is|are|was|were|been) (not |already )?(changed|written|created|removed)\b"
    r"|\bbefore (any|the first|its first) (write|change)\b",
    re.IGNORECASE,
)
# Each text is caught by one alternative of the pattern alone, so each word of the pattern has a text that fails without it.
CLAIMS = (
    "The step stopped with nothing done.",
    "The account is unchanged.",
    "The step stopped with no change.",
    "The step stopped with no changes.",
    "The step stopped with no write.",
    "The step stopped with no writes.",
    "The step stopped with no data in the store.",
    "The run changed the account.",
    "The step changed the account.",
    "The deploy changed the account.",
    "The step stopped after it changed the account.",
    "The step has changed the account.",
    "The step had changed the account.",
    "The step did change the account.",
    "The step did not change the account.",
    "The step didn't change the account.",
    "The step already changed the account.",
    "The step did write the policy.",
    "The step wrote the policy.",
    "The step has written the policy.",
    "The step did make the user.",
    "The step made the user.",
    "The step did create the user.",
    "The step created the user.",
    "The step did remove the user.",
    "The step removed the user.",
    "The password is changed.",
    "The policies are changed.",
    "The password was changed.",
    "The policies were changed.",
    "The password has been changed.",
    "The password was not changed.",
    "The password was already changed.",
    "The policy was written.",
    "The user was created.",
    "The user was removed.",
    "The step stopped before any write.",
    "The step stopped before any change.",
    "The step stopped before the first write.",
    "The step stopped before its first write.",
)
TRUE_TEXTS = (
    "Check the account before any repair.",
    "No run changes that account once it is there.",
    "Writing it would change what that holder may do, so the step stopped.",
    "one repair run, which makes it again from its password file",
    "a first bootstrap that did not end needs only the next deploy",
)


def claims_a_write(text: str) -> bool:
    return CLAIM.search(text) is not None

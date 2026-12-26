"""What a run made, and the one way it is removed: the run registry, the shared cleaner with its read-back by run label, and the teardown journal.

Failure modes (written before the code), each with the rule that closes it. "Cleanup removes something the run did not make":

1. A name read back from a listing, a reply or a configuration is removed. Closed: ``Cleaner`` takes only an ``Entry`` of its own registry, by identity, and
   removes by the name in that entry; no method takes a name, and a listing is read only to answer the read-back.
2. A resource is made and not recorded, so a later step must find it by a listing. Closed: ``Registry.add`` writes and fsyncs the entry before it returns, and a
   runner calls it before the create command; a write that is not whole raises, so the create does not run. Such an entry is pending: it gives no right to
   remove anything. Only a proof of the creation that is written after it does (``Registry.owns``): the create command that reported success
   (``Registry.created``), for a branch or tag a hash that Nessie answered for it (``Registry.confirm``), or, after a create whose end does not say what it
   did, the engine's own labels of the exact name (``Cleaner.prove``) or a host folder that was absent just before and is there just after. A stop, a crash or
   a write that fails at any point leaves the entry pending, so a resource that was there before (a folder, a probe key) is never removed.
   The engine's labels prove only an entry that a command which the run sent could have created (``Registry.sending``, ``sending_compose``), so a sweep after
   a command that failed claims nothing that only a later command makes. The mark is not saved, so a registry that is loaded again proves nothing by labels.
3. A recorded name belongs to someone else (a taken name, a deployed service). Closed: every name and label holds the run's random token (``add`` refuses
   another), and a Docker resource is removed or stopped only when the engine's one reply names that exact resource and its labels hold the entry's
   label (``names_entry``): the reply of another resource, or a label alone, proves nothing.
4. A branch or tag moved, or was replaced by a reference of the other kind, after the run's last step on it. Closed: a reference is deleted only while its live
   type is the entry's and its live hash is the last hash that the run confirmed from a creation, merge or commit answer; with no confirmed hash it is kept.
5. A folder name became a link to another folder. Closed: a link in the place of a registered folder is never followed or removed. A container that may
   mount a folder of the run is still there (a one-off that a stop, an exit of the client's own or a late create left): the teardown proves and removes
   the survivor with the run's exact name and label (``Cleaner.settle_launched``) and removes the folders only when the engine confirms that each container
   that the run made or launched is gone (``Cleaner.confirm_gone``, ``Cleaner.containers_gone``); else it keeps them and the read-back fails.
6. A removal exits 0 and removes nothing, or fails and says nothing. Closed: no exit code is the cleanup answer. ``read_back`` lists by each run label (every
   container, volume, network and image), every Nessie reference for the token (page by page, each page saying exactly whether more follow), every topic of
   the broker for the token and each registered object, and is true only when no entry is unresolved, nothing but the kept entries is there, each kept entry is
   there and no kept container runs. A listing that fails is no answer.
7. A resource without the run label is not found by the label's listing. A runner gives every resource it makes the run label, and a resource that the engine
   makes with no label (an anonymous volume) is removed with its container (``rm --volumes``). A create that failed and was followed by one that named no
   label (a volume that a mount names) is found by its name: ``read_back`` also lists every name of each registered Docker kind, and a registered name that
   is there and is not kept is not clean. A one-off container can still leave a volume with no label (its image declares one that no mount covers):
   ``admitted_launch.settled_one_off`` and the gate (``proven_gate.one_off``) read the name of every volume before the run's first one-off, and a volume that
   is there after the teardown and was not before fails the read-back (``volumes_clear``); it is never removed, because nothing proves it the run's.
8. A creation whose outcome the run does not know is read back as clean because a listing shows nothing yet, or hides it (an old version of an object). Closed:
   a pending entry is unresolved (``Registry.unresolved``) and never clean. A runner takes an entry out of that state without a proof only when the create
   command came back with its own answer (``Registry.end_creation``: a write that the bucket refused, a job that ended without its branch, a one-off container
   that is removed when it exits): the resource is still never removed, and the read-back judges it by its listing. A timeout, a lost connection, a stop or a
   client that a signal ended (a negative exit code, ``lost_answer``) is no such answer. The references of a local run's own Nessie go with the volume that
   holds it, which is read back by itself.
9. An unversioned delete of a probe key removes an object that was there before. Closed: a probe object is the run's only with the version ID that its own
   successful write returned, and only that version is deleted.
10. A resource of an earlier run with the same token carries the run's names and labels, so the run would take it for its own. Closed: before its setup, a
    local run starts only when a listing of every container, volume, network and image, which succeeds, shows no name that holds its token
    (``names_unused``); every name that the run gives holds it. A refused start registers nothing, so it removes nothing.
11. A topic of a broker that the run did not make holds no label, and a listing before its creation can lack it. Closed: a topic is registered by a name
    that holds the run's token, and it is deleted only when the registry holds the proof that the run made it (``Registry.created``), which the runner
    records only after the creation answered with exit 0. An attempt alone, with a refusal, an error or no answer, authorizes no deletion, also in a later
    teardown that loads the registry. The read-back lists the broker's topics by the token, so such a topic that is there is not clean.
12. The files that a catalog's tags name are removed while a tag remains, so the tag points at nothing: the removal of the catalog's volume was refused,
    or came later. Closed: a cleaner that names the volume of those files (``catalog_data``) removes it only after a read shows the catalog's own volume
    absent, or a read of each registered tag says that the catalog holds none. ``run_minimal.remove_registered`` removes that volume after the others of
    its kind.
13. A registry line is written in part, a handler of a command's errors takes the failed write for no answer, and a later write follows the part, so that the
    run holds in memory what its file does not hold and no later teardown can load the file. Closed: a write that fails raises ``RegistryWriteError``, which is
    no error that such a handler takes (``NO_ANSWER``); the registry then writes no further line and changes no entry; and a run saves a pass, and keeps
    anything for a pass, only when its file loads back as the run holds it (``Registry.whole``).

14. A Kubernetes object that the run did not make is deleted, or one that the run left is read back as gone. Closed: an object (a pod, namespace, config map,
    service account, job or deployment) is registered by its namespace and its name, which holds the run's token, with the run label. It is proved only by
    the UID that its own create command answered, in a reply of that exact name, namespace and label (``cluster_created``). It is deleted only after a read of
    exactly that name shows the proved UID and the run label, and the deletion carries that UID as its precondition, which the API server applies in the same
    step: an object that took the name after the read is refused and stays. The read-back lists every cluster kind by the run label in every namespace, and
    each registered name by itself. A reply that is not one list of the cluster's own form is no answer.

15. A folder on a host, or in a container there, that the run did not make is removed, or one that the run left is read back as gone. Closed: such a folder
    (``hostfolder``) is registered by its whole plain path, whose last part holds the run's token, with the run label. It is proved only by the run's own
    exclusive create of that path, which fails when anything is there (``Registry.created``, with the identity that the run read in that same step); a create
    with its own other answer proves nothing (``Registry.end_creation``). The cleaner reaches it through an adapter alone: it removes it only after the
    adapter says that a real folder of exactly that path is there, and the read-back takes it as gone only when the adapter says that nothing is. No
    answer, and anything else at the path, is neither. What the adapter (or, for the one folder of a host runner, the host's own check) last said is the
    folder's observation (``Registry.observe``): the run's report of what it leaves for its owner names the folder when that says that it is still there or
    says nothing, and the local disk is never asked about it.

16. A directory takes the place of a registered folder, or of the folder that was moved for its removal, after a check and before the operation that the
    check allowed, and it is removed or overwritten in the place of the original, which is left, and the cleanup reads as clean. Closed: the proof of a folder
    holds the identity of the directory that the run's own create made (the device and the inode number, read right after that create and written with the
    proof; ``folder_identity``), and the removal never acts on a name that another actor can replace after the check. The folder is moved by a rename that
    refuses an existing name (``rename_noreplace``: ``renameat2`` with ``RENAME_NOREPLACE`` on Linux, ``renamex_np`` with ``RENAME_EXCL`` on macOS, and no
    move at all where neither exists) into a staging folder that the run made (mode 0700, registered before it was made, made exclusively, its identity
    recorded, journaled and admitted by the run's placement), under a name made for the entry that cannot exist yet. What was moved is read there, and only
    a directory of the registered identity is removed; any other is put back by the same refusing rename and the removal fails. A removal that a stop cut
    after the move is finished by the next one of the same run, and until then the read-back sees the staged name. Both older names of the removal
    (``.removing`` and ``.removing<number>``) are read the same way: a folder of the registered identity there is moved and removed, and any other is never
    touched, and the read-back is not clean while one is there. A folder on a host is removed only by the adapter's ``delete(path, identity)``, which must
    refuse any other identity in that one step. A folder with no identity in its proof (a path of another computer that a runner registers as a ``folder``)
    is never removed here. A replacement is never removed, and the entry reads as not clean. Every move and removal of a folder of this computer goes
    through the placement of the run that placed and admitted that folder (``data_cache``): a folder that an earlier or interrupted run recorded is never
    moved or removed, and ``Registry.surviving_folders`` names it for the owner.

Design M4 (owner, Dec 5 2026), "a Docker resource of another is removed, or one that the run left is read back as gone":

17. A launch takes a name that is there already, or that an earlier launch of the run used, and the cleanup removes what the run did not make. Closed: each
    container, volume, network, image tag and Compose project that a runner launches is named by ``launch_name`` (the run's token and a fresh random
    suffix), registered, and checked free by the one shared rule (``name_free``: true only on a whole, clean reply with empty standard error) before the
    launch, by the one launch path (``admitted_launch.launch``); the free mark (``Registry.clear``) is written and fsynced before the command is sent. A name
    that is not free refuses the launch, which sends nothing and marks nothing.
18. The cleanup removes by an owner proof that a reply can fake or by an ID that a second read gave (a label, a listing, two labels of one key). Closed: a
    name marked free is the run's by that mark alone, and the cleanup removes it by its exact name; it reads no label and no ID, and it never names a name
    that the run did not register and mark free.
19. A removal exits 0 and leaves the name, or a read of its absence times out or names another name, and the cleanup counts it as done. Closed: a removal is
    done only when a later read by ``name_free`` shows the name absent; each of ``REMOVAL_ATTEMPTS`` attempts removes and reads again, a read that times out
    or does not answer is one failed attempt and never ends the attempts early, and a name that no attempt proved absent is kept in ``Cleaner.left`` as
    possibly left behind.
20. The read-back passes on an unclear reply. Closed: it reads each registered Docker name once, by ``name_free`` (a kept one by a whole, clean inspect and,
    for a container, a whole, clean ``false`` for running), and is clean only when each one is proved absent, or kept and there.
21. A launch refused because its name was not free (lead answer d, Dec 5 2026) leaves its name registered, so the cleanup removes what another owner holds
    or the read-back counts it as left. Closed: the refusal is written as a ``refused`` mark before ``NameTaken`` is raised; a refused name is never removed,
    is no pending entry and is not read back, until a later free read of it marks it free.
22. An unreadable label reply or a failed listing is taken as proof that a resource is absent, or that a kept one is there (the Low of M4.4 round 1).
    Closed: ``present_labels`` gives the labels only for a whole, clean inspect that a whole, clean listing confirms, ``None`` only for an inspect that shows
    nothing and a whole, clean, empty listing, and raises for anything else; ``Cleaner.present`` takes a label reply only whole (``whole_labels``).

Rule M4.2 (lead, after the third rejected round of design M4), "the cleanup reports clean before a launch settled" (finding H1):

23. A launch's command is cut after its process started (its deadline, a stop, a client that a signal ended), the engine still makes its names, and the
    cleanup reads them absent and reports clean; or the process ends during the command, and a later teardown that loads the registry knows nothing of the
    launch. Closed: the launch ledger, in the same file as the entries. Each launch through the one launch path writes a ``launch`` line with the numbers of
    the entries that its command can make before its command is sent (a line that cannot be written sends nothing), and one ``outcome`` line when the
    command ends: ``returned`` (it came back with its own answer), ``unstarted`` (no process that can create anything started: only plain Docker reads,
    or none) or ``lost`` (it raised after such a process started, or its client ended by a signal). A launch with no outcome line is never settled: its
    process may still run, in this process or in another that holds the same file, so no name of it is removed and no read of any listing settles it
    (``Registry.awaiting``). A lost launch is settled only when, after its outcome line, a whole, clean read showed each of its names there and a later read
    proved it absent (a ``gone`` line, which counts only for the launches whose outcome line came before it, in memory and in the file alike): no exit
    status and no empty listing proves it, as for a one-off of the Spark slot (``slot_teardown``). Until every launch is settled, each name of an unsettled
    launch is unresolved, the run's own data stays (``Cleaner.containers_gone``) and the read-back is not clean (``Registry.unsettled_launches``). A launch
    names each entry once: a list with an entry twice is refused before any line is written.

Round 4 of built images (lead, after the third rejected review), "a settlement decided by a local signal instead of one run-wide durable record":

24. A lost build's tag, or a name of another launch, is removed and read back as settled while a process of the launch, or of a read that settles it, may
    still run: the sweep took an exception, a retry or a thread's watch for the end of that process. Closed: the ledger records the processes of each launch
    and writes no outcome line while one may still run (``admitted_launch`` failure mode 24); the reads of the cleanup that settle an unsettled name are one
    launch of the ledger (``Cleaner.remove_unsettled``), whose processes are counted the same way, so a sweep that left a read running leaves its launch
    pending, no later sweep removes the name, and the read-back is not clean.

Round 5 of built images (lead, after the fourth rejected review), "a Docker process of the run that no counted launch holds":

25. A survivor of a read or a removal of the cleanup (the absence read after a removal, the check of a container, a proof by labels) left no pending launch,
    and a retry of the removal started beside it, so a tag that a lost build left was removed again and the cleanup read clean while a reader of the run may
    still run. Closed: the cleaner reaches Docker only through ``Cleaner.read`` and ``Cleaner.docker``, each of which is a counted launch of the ledger
    (``admitted_launch.reading``, failure mode 25 of ``admitted_launch``), and the removal attempts of a name stop
    as soon as a process of the run may still run (``admitted_launch.may_run``): no retry starts beside it, the name is kept, the launch that holds the
    process has no outcome line and the cleanup is inconclusive.

Round 6 of built images (lead, after the fifth rejected review), "a settlement on a side path outside the one ledger":

26. Round 5 let a removal run as it was when its launch line could not be written, kept the real reply of a cleanup command aside from the classifier, and
    ran the read-back of a sealed registry with no record of its processes. So a second removal deleted a tag beside a reader that may still run, a removal
    whose client a signal ended was recorded as returned, and a read-back whose client outlived its kill saved a pass. Closed (``admitted_launch`` failure mode
    26): a launch line that cannot be written starts no removal and no retry (``Cleaner.remove`` keeps the name, the cleanup is inconclusive); the ledger
    classifies each launch from the real replies of its commands (``admitted_launch.counted``); and a process of the read-back is held by the run's in-memory
    record, so the read-back is not clean while one may still run (``Cleaner.survivors``).

Round 9 of built images (owner decision B, Dec 15 2026), "a removal of an image tag that no reply can prove":

27. Rounds 4 to 8 removed an image tag when the registry settled it, held every tag after a lost reply and read the tag back, and each round found another
    reply (a timed-out removal, a lost verification, a cut listing) that a retry or a later read took for the tag's state. Closed by removing the removal: a
    run never removes or untags an image tag, on a pass, a failure, a deadline or a stop (``KEPT_DOCKER_KINDS``). The tag is unique to its run, is refused when
    a tag of that name exists before its build, is named in this file and stays. Rules 24 to 26 above now hold for the other kinds (``REMOVED_DOCKER_KINDS``)
    alone; a lost build of an image settles with no read of its tag, and a build whose process may still run still keeps the cleanup inconclusive. The
    operator's one explicit command, ``python -m tests.fast.image_tag prune``, removes the tags that a registry file lists (``tests.fast.image_prune``).

Rule M4.2 (lead, after the fourth round's review), "the cleanup reads another daemon than the one that holds what the run made" (finding H2):

28. The run names no daemon, or names a Docker context, so the Docker CLI chooses the daemon at each command or in each later process: after ``docker context
    use`` the cleanup reads another daemon, finds nothing there and reports clean. Closed: the run context resolves one concrete endpoint as the run starts, on
    the default context too, and every command names it (``RunContext.resolve``). The endpoint is a Unix socket of this computer with no TLS settings, and a
    configuration that cannot be read resolves nothing (owner, Dec 16 2026). The registry holds it in a ``daemon`` line before the first Docker name; a
    run whose endpoint cannot be resolved registers no Docker name, so it launches nothing (``DaemonUnresolved``). A later teardown takes the recorded
    endpoint (``kept_registry``), and no Docker command of a registry goes to another one (``Registry.require_record``).

29. A name whose stop or removal the run asked for is launched again, so a command of the run acts on, or claims, what another made under it since. Closed: a
    name is retired in a ``retired`` line, which the file holds before the removal is asked (the cleanup) and before the first Docker command of a recreate,
    which checks the seal in the same step (``Registry.replacing``); a retirement that cannot be written stops the recreate, and no launch takes a retired
    name, also from a registry that was loaded again.

Rule M4.2 (lead, after the fifth round's review), "cleanup trusts a daemon address, a container name or a file write that was not resolved and verified
before the first Docker command". One rule closes the class: the registry file is the run record. It holds the resolved endpoint of the run's daemon, the
effective name of every container that a launch can start and every retirement and Compose override that a launch depends on, and every launch, read-back,
recreate and cleanup reads it back before its Docker commands.

30. The run goes on from what it holds in memory: a line that the file does not hold, a file that was changed or an endpoint that the record does not name.
    Closed: each line is read back as it is written, and ``Registry.require_record`` compares the whole file, and the endpoint of this process, with what the
    run holds before a Docker command. A record that does not read back launches nothing (``RecordUnread``) and sends no command of the cleanup
    (``RecordRefused``).
31. A name is stopped, removed or replaced while the fact that protects it is not on disk: a retirement whose line failed, a Compose override whose file
    failed, or one name under two entries. Closed: a retirement counts only once its line read back, and a removal is asked only then, also at a retry; an
    override counts only once its file and then its line read back (``Registry.name_in_override``), and a later launch of its project checks that the file
    still names it (``Registry.require_overrides``); and a name that any entry holds is refused (``Registry.add``).
32. A service's container is recorded under the generated name while its declaration gives it another, so the launch reads the wrong name free and the cleanup
    deletes what the real container still mounts. Closed: one resolver gives the effective name of each service's container for the whole closure of a start
    (``effective_containers``) and refuses a declaration that does not decide it, ``extends`` included.

"A stop or a crash leaves no trace of what was done": each teardown step appends one fixed line to ``journal.jsonl`` and fsyncs it before the next step
(``Journal``), and a step name that the runner's source does not write, or a result that is not exactly true or false, is refused.

The registry holds names that the run composed from its token and source text, and for a reference the hash that Nessie answered. It stays in the run folder,
which Git ignores, for a later teardown; no record, log, attachment or console line holds any of it.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import hashlib
import json
import os
import posixpath
import re
import secrets
import stat
import sys
import threading
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlencode

import yaml

from scripts.process import TimeoutExpired
from scripts.stack.groups_k3s import Asked, bound_deletion, bound_object, list_problem
from scripts.stack.guard.compose_guard import TRIAL_SUFFIX
from scripts.stack.nessie import NessieError
from scripts.stack.tags import reference_items
from tests.e2e.run_record import output_lines, proven_absent, strict_document, whole_line
from tests.fast import data_cache
from tests.fast.tool_reply import passed_deadline

REGISTRY_FILE = "registry.jsonl"
JOURNAL_FILE = "journal.jsonl"
RUN_LABEL = "surgical-risk.run"
COMPOSE_LABEL = "com.docker.compose.project"
# Owner decision B (Dec 15 2026, round 9): a run removes no image tag. The Docker kinds that it removes, and the one that it keeps.
REMOVED_DOCKER_KINDS = ("container", "volume", "network")
KEPT_DOCKER_KINDS = ("image",)
DOCKER_KINDS = (*REMOVED_DOCKER_KINDS, *KEPT_DOCKER_KINDS)
# The cluster kinds whose names launch through the one launch path (lead answer Q3 c): the run's probe pods.
LAUNCHED_CLUSTER_KINDS = ("pod",)
# The kinds of a launch through the one launch path (``admitted_launch.launch``).
LAUNCHED_KINDS = (*DOCKER_KINDS, *LAUNCHED_CLUSTER_KINDS)
TOPIC = "topic"
REFERENCE_KINDS = {"branch": "BRANCH", "tag": "TAG"}
OBJECT = "object"
# The Kubernetes kinds. Each is namespaced but a namespace, and each is registered by "<namespace>/<name>" (a namespace by its name alone).
NAMESPACE_KIND = "namespace"
CLUSTER_KINDS = ("pod", NAMESPACE_KIND, "configmap", "serviceaccount", "job", "deployment")
# A folder on a host, or in a container there, which this computer reaches only through the cleaner's adapter.
HOST_FOLDER = "hostfolder"
# A launch of a job on a deployed orchestrator, named by the launch's own token: the runner resolves it to the run that carries that token, or to none, and
# ends its entry; the cleaner never removes anything for it.
DAGSTER_LAUNCH = "dagsterlaunch"
# What names the directory that a folder's own create made, as a computer's ``stat`` gives it: the device and the inode number.
IDENTITY = re.compile(r"[0-9]{1,20}:[0-9]{1,20}")
# The name that a folder is moved to, beside it, for its removal: it holds the run's token because the folder's name does.
REMOVING = ".removing"
# The first part of the name of the staging folder that a run makes beside its folders, to move each one into for its removal; the run's token follows.
STAGING = "removing_"
# The flags of the two calls that move a name and refuse a name that exists: ``renameat2`` of Linux and ``renamex_np`` of macOS.
RENAME_NOREPLACE = 1
RENAME_EXCL = 0x4
AT_FDCWD = -100
# The kinds of a folder that a run leaves for its owner: one of this computer and one on a host.
FOLDER_KINDS = ("folder", HOST_FOLDER)
KINDS = (*DOCKER_KINDS, "folder", OBJECT, TOPIC, *REFERENCE_KINDS, *CLUSTER_KINDS, HOST_FOLDER, DAGSTER_LAUNCH)
CLUSTER_NAMESPACE = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?")
CLUSTER_NAME = re.compile(r"[a-z0-9](?:[-a-z0-9.]{0,251}[a-z0-9])?")
# The UID that the cluster gives each object.
UID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
CLUSTER_DELETE_SECONDS = 120
# The API path of one object of each cluster kind, which ``kubectl delete --raw`` takes in place of a kind and a name.
# The raw API collection of each cluster kind, by its API group's path and its plural, and the kind of the list that the API writes for it. A read of a list
# goes to that raw path (``kubectl get --raw``): kubectl's own ``List`` drops the header that shows whether the list is whole.
CLUSTER_COLLECTIONS = {
    "pod": ("/api/v1", "pods"),
    NAMESPACE_KIND: ("/api/v1", "namespaces"),
    "configmap": ("/api/v1", "configmaps"),
    "serviceaccount": ("/api/v1", "serviceaccounts"),
    "job": ("/apis/batch/v1", "jobs"),
    "deployment": ("/apis/apps/v1", "deployments"),
}
# The kind and the API version (group/version) of the objects of each cluster kind: a creation reply and each listed row count only as those.
CLUSTER_TYPES = {
    "pod": ("Pod", "v1"),
    NAMESPACE_KIND: ("Namespace", "v1"),
    "configmap": ("ConfigMap", "v1"),
    "serviceaccount": ("ServiceAccount", "v1"),
    "job": ("Job", "batch/v1"),
    "deployment": ("Deployment", "apps/v1"),
}
CLUSTER_PATHS = {
    "pod": "/api/v1/namespaces/{namespace}/pods/{name}",
    NAMESPACE_KIND: "/api/v1/namespaces/{name}",
    "configmap": "/api/v1/namespaces/{namespace}/configmaps/{name}",
    "serviceaccount": "/api/v1/namespaces/{namespace}/serviceaccounts/{name}",
    "job": "/apis/batch/v1/namespaces/{namespace}/jobs/{name}",
    "deployment": "/apis/apps/v1/namespaces/{namespace}/deployments/{name}",
}
RUN_HEX = re.compile(r"[0-9a-f]{6,32}")
NAME = re.compile(r"[A-Za-z0-9_./:@=-]{1,512}")
# A folder's whole path, which may hold other printable characters (a temporary folder of macOS can hold "+").
FOLDER = re.compile(r"/[^\x00-\x1f]{1,1023}")
HASH = re.compile(r"[0-9a-f]{64}")
# The version ID that a write to a versioned bucket returns. A value that starts with "-" would be read as an option of the command line that deletes it.
VERSION = re.compile(r"[A-Za-z0-9._+=/][A-Za-z0-9._+=/-]{0,1023}")
# What the command line prints when a write named no version, and the ID of an object of a bucket whose versioning is off: neither names one version.
NO_VERSIONS = ("None", "null")
LABEL_FORMAT = {"container": "{{json .Config.Labels}}", "image": "{{json .Config.Labels}}", "volume": "{{json .Labels}}", "network": "{{json .Labels}}"}
# The read of one Docker resource that proves it the run's: the name that the engine gives it (a container's with its leading "/", an image's tags) and its
# labels, in one reply, so a reply proves only the exact resource that it names (``owner_shown``).
OWNER_FORMAT = {
    "container": '{"Name":{{json .Name}},"Labels":{{json .Config.Labels}}}',
    "image": '{"Tags":{{json .RepoTags}},"Labels":{{json .Config.Labels}}}',
    "volume": '{"Name":{{json .Name}},"Labels":{{json .Labels}}}',
    "network": '{"Name":{{json .Name}},"Labels":{{json .Labels}}}',
}
LISTINGS = {
    "container": (["ps", "--all"], "{{.Names}}"),
    "volume": (["volume", "ls"], "{{.Name}}"),
    "network": (["network", "ls"], "{{.Name}}"),
    "image": (["image", "ls"], "{{.Repository}}:{{.Tag}}"),
}
# An image repository as the Docker CLI's reference grammar has it: an optional registry host (a name, possibly mixed case, or a bracketed IPv6 address, with
# an optional port) and then lowercase path parts joined by single slashes.
_HOST_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
_PATH_PART = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
IMAGE_REPOSITORY = rf"(?:(?:{_HOST_LABEL}(?:\.{_HOST_LABEL})*|\[[0-9A-Fa-f:]+\])(?::[0-9]+)?/)?{_PATH_PART}(?:/{_PATH_PART})*"
# The one form of each listing's lines: an engine reply that is not one such name per line is no answer, so a name of the run cannot hide in it.
LISTED_NAME = {
    "container": re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*"),
    "volume": re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*"),
    "network": re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*"),
    "image": re.compile(rf"(?:{IMAGE_REPOSITORY}|<none>):(?:[A-Za-z0-9_][A-Za-z0-9_.-]{{0,127}}|<none>)"),
}
REMOVALS = {"container": ["rm", "--force", "--volumes"], "volume": ["volume", "rm"], "network": ["network", "rm"]}
# The attempts of the cleanup to remove one name and prove it absent (failure mode 19), and the random suffix of a launch name, in bytes.
REMOVAL_ATTEMPTS = 3
SUFFIX_BYTES = 4
NOT_FOUND_STATUS = 404
REFERENCE_MISSING = "REFERENCE_NOT_FOUND"
STOP_SECONDS = 30
# The confirmed states of a launch that ended (failure mode 23): its own answer, no process that can create anything started, or its answer was lost.
RETURNED, UNSTARTED, LOST = "returned", "unstarted", "lost"
LAUNCH_STATES = (RETURNED, UNSTARTED, LOST)
# The exit that a one-off's launch gives when it gave no answer (``admitted_launch.settled_one_off``), and when it launched nothing because the volumes
# could not be listed first.
LOST_EXIT = -1
NOT_LAUNCHED = 1
# The errors of a command, a catalog call or a file call that say nothing about the resource.
NO_ANSWER = (TimeoutExpired, TimeoutError, OSError, RuntimeError, ValueError, KeyError, TypeError)

Docker = Callable[[list[str]], tuple[int, str]]
# A ``docker`` that gives standard error apart: the exit code, standard output and standard error of each command.
Reader = Callable[[list[str]], tuple[int, str, str]]
# One ``kubectl`` command, with the text of its standard input when the command reads one.
Kubectl = Callable[..., tuple[int, str]]


@dataclass(frozen=True)
class Entry:
    """One resource that the run records before it makes it: its kind, its exact name and the label that its removal checks."""

    number: int
    kind: str
    name: str
    label: str


@dataclass(frozen=True)
class Confirmed:
    """A container that the run did not make, by its full ID, which the owner confirmed for this run (``GateState.confirm``)."""

    identity: str

    def __post_init__(self) -> None:
        if HASH.fullmatch(self.identity) is None:
            raise ValueError("a confirmed container is named by its full ID")


# What a run may do to a Docker name of its own, each with the kinds that have it, and to a container that the owner confirmed. ``act_words`` alone writes a
# stop, kill, start, restart or removal word.
ACTS: dict[str, tuple[str, ...]] = {
    "stop": ("container",),
    "kill": ("container",),
    "start": ("container",),
    "restart": ("container",),
    "remove": REMOVED_DOCKER_KINDS,
}
CONFIRMED_ACTS = ("stop", "start")


def act_words(verb: str, target: Entry | Confirmed, *, seconds: int = STOP_SECONDS, identity: str | None = None) -> list[str]:
    """The words of ``verb`` for the Docker name of the entry ``target``, with a grace period of ``seconds`` for a stop, or for the ID of a confirmed container,
    whose stop keeps the container's own grace period. With ``identity``, the full ID that the run recorded when it made the container or network of the entry,
    the words name that ID in place of the name. A verb that the target does not have is a ``ValueError``, as is an ID that is not whole."""
    if isinstance(target, Confirmed):
        if verb not in CONFIRMED_ACTS:
            raise ValueError("a confirmed container has no such act")
        return [verb, target.identity]
    if target.kind not in ACTS.get(verb, ()):
        raise ValueError("the kind of the entry has no such act")
    if type(seconds) is not int or seconds < 0:
        raise ValueError("a planned stop has a whole number of seconds")
    if identity is not None and (target.kind not in ("container", "network") or not isinstance(identity, str) or HASH.fullmatch(identity) is None):
        raise ValueError("only a container or a network is named by its full ID")
    named = target.name if identity is None else identity
    if verb == "stop":
        return ["stop", "--time", str(seconds), named]
    return [*REMOVALS[target.kind], named] if verb == "remove" else [verb, named]


def append_line(path: Path, document: dict[str, object]) -> None:
    """Append one JSON line to ``path`` and fsync it before the call returns."""
    data = memoryview((json.dumps(document, sort_keys=True) + "\n").encode())
    descriptor = os.open(data_cache.write_path(path), os.O_WRONLY | os.O_APPEND)
    try:
        while data:
            written = os.write(descriptor, data)
            if written <= 0:
                raise OSError("a line cannot be written whole")
            data = data[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def create_file(path: Path) -> None:
    """Make an empty file that did not exist (journaled when it is made, ``data_cache.create_file``), and fsync it and its folder so that its name survives a
    crash."""
    os.close(data_cache.create_file(path, 0o600))
    folder = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(folder)
    finally:
        os.close(folder)


def read_lines(path: Path) -> list[dict[str, Any]]:
    """The documents of a file of JSON lines. A line that is not one whole object with each key once is a ``ValueError``."""
    text = path.read_text()
    if text and not text.endswith("\n"):
        raise ValueError("the last line is not whole")
    documents = [document for document in (strict_document(line) for line in output_lines(text) or []) if isinstance(document, dict)]
    if len(documents) != len(output_lines(text) or []):
        raise ValueError("a line is not an object")
    return documents


class RegistryWriteError(Exception):
    """A line of the run registry could not be written whole. It is no ``OSError`` and no ``RuntimeError``, so no handler of the errors of a command, a service
    or a file takes it for an answer. It fails the run of ``state`` for the Docker step gate as it is made (rule G3), whatever the file holds later; no class
    below it has a constructor of its own."""

    def __init__(self, state: GateState, text: str) -> None:
        state.fail()
        super().__init__(text)


class RegistrySealed(Exception):
    """The registry was sealed before a launch, so the launch is refused and nothing of it is recorded. It is no failure of the record: the cleanup of the run
    still sends its commands. Like ``RegistryWriteError`` it is no answer of a command, a service or a file."""


UNWRITTEN = "a line of the run registry could not be written whole, so the registry takes no further line"
# Rule G3 of the Docker step gate (``docker_gate``): the fixed text of the refusal that a failed read or write of the run record, or of a Compose override
# that it names, makes for every later Docker command of the run, wherever on the launch path it failed.
RECORD_REFUSED = "docker gate: the run record did not read back or names no usable daemon, so no later Docker command of the run is sent"


class RecordUnread(RegistryWriteError):
    """The run record does not read back as the run holds it (failure mode 30): its file, or a Compose override that it names. It is a ``RegistryWriteError``,
    so no handler of the errors of a command takes it for an answer, and nothing launches."""


class RecordRefused(RuntimeError):
    """A Docker command of the cleanup or of the read-back was not sent, because the run record did not read back or names no daemon that can be used (failure
    mode 30). It is a ``RuntimeError``, so for the cleanup it is no answer: the name stays, and nothing reads back clean."""


def last_line_is(path: Path, before: int, document: dict[str, object]) -> bool:
    """Whether the file of ``path``, which held ``before`` bytes, now holds exactly the line of ``document`` after them."""
    expected = (json.dumps(document, sort_keys=True) + "\n").encode()
    with path.open("rb") as file:
        file.seek(before)
        return file.read() == expected


@dataclass(eq=False)
class GateState:
    """What the Docker step gate (``docker_gate``) holds of one run in this process (rules G3 and G4): made with the run, before its folder, its registry and
    its first refusal, and shared by every registry that the run reads (``Registry.join``)."""

    # The refusal that stops every later Docker command of the run, set once and never cleared, and each refusal's fixed text.
    failed: str = ""
    refusals: list[str] = field(default_factory=list)
    # The Docker entries possibly left behind (the cleaner's ``left``) and those that a read proved absent (the cleaner's ``gone``).
    left: set[Entry] = field(default_factory=set)
    gone: set[Entry] = field(default_factory=set)
    # The containers that the run did not make and that the owner confirmed for a stop and a start (``Gate.confirmed``).
    confirmed: set[Confirmed] = field(default_factory=set)
    # The full ID that each ``create`` of the gate answered (``Gate.create``), with the entry whose name and label it gave the container.
    made: dict[str, Entry] = field(default_factory=dict)
    # The standard error of each plain Docker command that the gate sent (``docker_gate``), as ``LOCAL_DOCKER_ERRORS`` keeps it off the gate; never saved.
    errors: list[str] = field(default_factory=list)
    registries: list[Registry] = field(default_factory=list)
    # The run context on the daemon that an earlier run recorded, for the later teardown of what that run kept (``kept_registry``).
    context: RunContext | None = None

    def confirm(self, identity: str) -> Confirmed:
        """Record that the owner confirmed the container with the full ID ``identity`` for this run."""
        target = Confirmed(identity)
        self.confirmed.add(target)
        return target

    def refuse(self, reason: str, *entries: Entry, sticky: bool = False) -> None:
        self.refusals.append(reason)
        self.left.update(entry for entry in entries if entry.kind in DOCKER_KINDS)
        if sticky and not self.failed:
            self.failed = reason

    def fail(self) -> None:
        """A read or a write of the run record, or of a Compose override that it names, failed, so the gate refuses every later Docker command of the run,
        whatever the file holds later."""
        if not self.failed:
            self.refuse(RECORD_REFUSED, sticky=True)


class GateRefused(RuntimeError):
    """A step that reached the gate (``tests/fast/proven_gate.py``) with a result that does not prove it, or a settlement of the registry written in a
    gated runner's own code. Its text is fixed."""


SETTLED_BESIDE_GATE = "a gated run's registry is settled only through the gate"


def _from_gate() -> bool:
    """Whether the gate (``tests/fast/proven_gate.py``) is making this settlement, in this thread, now. It gives nothing that settles a registry."""
    # Imported here: the gate imports this module.
    from tests.fast import proven_gate

    return proven_gate._settling()


class Registry:
    """The resources of one run, in ``registry.jsonl`` of its run folder, appended before each is made. A runner writes it from more than one thread, so each
    write holds one lock: its line is whole in the file, and its change of the entries is one step."""

    def __init__(self, folder: Path, run: str, *, create: bool = True, gated: bool = False, state: GateState | None = None) -> None:
        if RUN_HEX.fullmatch(run) is None:
            raise ValueError("the run's token is lower case hexadecimal digits")
        self.run = run
        # A gated run's registry takes a settlement (``confirm``, ``created``, ``end_creation``, ``one_off_returned``) only while the gate makes it, in its
        # own thread: a runner's own code, a helper module, a thread or a callback that calls it is refused.
        self._gated = gated
        self.path = folder / REGISTRY_FILE
        # Where the run may write, as its placement check found it (``data_cache.place``); set by ``MinimalRun.start`` or by the first scratch folder.
        self.placement: data_cache.Placement | None = None
        self._lock = threading.Lock()
        self._unwritten = False
        self._entries: list[Entry] = []
        self._hashes: dict[int, str] = {}
        # The entries with a proof of their creation, each with the version ID of a probe object, and those whose create command ended without one.
        self._created: dict[int, str | None] = {}
        self._identities: dict[int, str] = {}
        self._ended: set[int] = set()
        # The launches that marked each entry as sent, each by a token of its own (``sending``).
        self._sent: dict[int, set[object]] = {}
        # The Docker entries whose names a read showed free right before their launch (``clear``): the run's by that mark alone (design M4).
        self._free: set[int] = set()
        self._refused: set[int] = set()
        # Rule M4.1(b), in this process only: the entries whose launch command has not returned yet (``launching``), each with its count of open launches.
        # Rule M4.1(c), in the file too (failure mode 29): the Docker entries whose names no launch takes again (``retire``, ``replacing``).
        self._open: dict[int, int] = {}
        self._retired: set[int] = set()
        # The retirements that the run's own Compose removal wrote (``retire`` with ``removed``): only those may an approved redeploy take again (``again``).
        self._removed: set[int] = set()
        # The retirements that this process asked for, written or not: a name whose retirement could not be written is not launched again here either.
        self._spent: set[int] = set()
        # Failure mode 30: what each service of a registered Compose project brings up and the effective name of its container, by project, and the Compose
        # override that names each recreated service's container: the entry's number and the file.
        self._projects: dict[str, dict[str, dict[str, Any]]] = {}
        self._overrides: dict[str, dict[str, tuple[int, str]]] = {}
        # The launch ledger (failure mode 23): the entry numbers of each launch (launch 1 first), the state of each that ended, and for each launch the
        # entries that a read showed there after its outcome line and a later read proved absent.
        self._launches: list[tuple[int, ...]] = []
        self._outcomes: dict[int, str] = {}
        self._gone_after: dict[int, set[int]] = {}
        # The volume that holds the run's own Nessie, when it has one.
        self._catalog: Entry | None = None
        # What the authority of each folder entry (the local disk, the host's adapter or the host's own check) last said of it: True when it is still there.
        # In memory only: a registry that is loaded again has seen nothing, and the report then asks the local disk for a local folder.
        self._seen: dict[int, bool] = {}
        self.noted = 0
        # Whether this registry was read from the file of an earlier run (``load``): the run that holds it did not start it.
        self.loaded = False
        # Set for the read-back (``seal``): no entry is added and no mark is made after it.
        self._sealed = False
        # Kept in memory only, never in the file: the names of every volume before the run's first one-off (``admitted_launch.settled_one_off``), the
        # containers that the teardown could not confirm gone, and whether the last read-back found a volume that was not there before that one-off.
        self.volumes_before: frozenset[str] | None = None
        self._not_gone: set[int] = set()
        self.new_volumes = False
        # Failure mode 28: the endpoint of the run's Docker daemon, on disk before the first Docker name.
        self._daemon: str | None = None
        self.state = GateState() if state is None else state
        self.state.registries.append(self)
        # Whether a Docker step gate (``docker_gate``) was made for the run: from then on only it starts a process inside a launch of the run (rule G1).
        self.step_gated = False
        if create:
            self.begin()

    def join(self, state: GateState) -> None:
        """Share ``state``, the one of the run that reads this registry, from here on, with every registry that shares this one's: what they refused, left
        behind or proved absent so far is the run's. Two registries of different daemons fail the run for the gate."""
        held = self.state
        if held is state:
            return
        state.refusals.extend(held.refusals)
        state.failed = state.failed or held.failed
        state.left |= held.left
        state.gone |= held.gone
        state.confirmed |= held.confirmed
        if state.context is not None and held.context is not None and state.context != held.context:
            state.fail()
        state.context = state.context or held.context
        for registry in held.registries:
            registry.state = state
            state.registries.append(registry)

    def context(self) -> RunContext:
        """The run context of this registry's Docker commands: this process's, or the one on the daemon that an earlier run recorded (``GateState.context``)."""
        return self.state.context or CONTEXT

    def begin(self) -> None:
        """Create the registry's file and write its first line, for a registry that was made with ``create=False``. A fault of either is a failed write of the
        registry."""
        with self._lock:
            try:
                data_cache.keep(self.path.parent)
                create_file(self.path)
            except Exception as error:
                self._unwritten = True
                raise RegistryWriteError(self.state, UNWRITTEN) from error
            self._write({"event": "run", "token": self.run})

    @classmethod
    def load(cls, path: Path) -> Registry:
        """The registry of an earlier run, for its teardown. A line that is not whole or not of this form refuses the whole file."""
        lines = read_lines(path)
        if not lines or lines[0].keys() != {"event", "token"} or lines[0]["event"] != "run":
            raise ValueError("the registry has no run line")
        loaded = cls(path.parent, str(lines[0]["token"]), create=False)
        loaded.path = path
        loaded.loaded = True
        for line in lines[1:]:
            if line.get("event") == "daemon" and line.keys() == {"event", "endpoint"}:
                loaded._daemon = loaded._recorded_endpoint(line["endpoint"])
            elif line.get("event") == "add" and line.keys() == {"event", "number", "kind", "name", "label"}:
                entry = loaded._checked(line["number"], line["kind"], line["name"], line["label"])
                loaded._unheld(entry)
                loaded._entries.append(entry)
            elif line.get("event") == "project" and line.keys() == {"event", "project", "services"}:
                loaded._projects[str(line["project"])] = loaded._project_services(line["project"], line["services"])
            elif line.get("event") == "override" and line.keys() == {"event", "number", "project", "service", "file"}:
                number = loaded._override_number(line["number"], line["project"], line["service"], line["file"])
                loaded._overrides.setdefault(str(line["project"]), {})[str(line["service"])] = (number, str(line["file"]))
            elif line.get("event") == "hash" and line.keys() == {"event", "number", "hash"}:
                loaded._hashes[loaded._reference_number(line["number"], line["hash"])] = line["hash"]
            elif line.get("event") == "created" and line.keys() in ({"event", "number"}, {"event", "number", "version"}, {"event", "number", "identity"}):
                found = loaded._creation_number(line["number"], line.get("version"), line.get("identity"))
                loaded._created[found] = line.get("version")
                if "identity" in line:
                    loaded._identities[found] = line["identity"]
            elif line.get("event") == "uid" and line.keys() == {"event", "number", "uid"}:
                loaded._created[loaded._uid_number(line["number"], line["uid"])] = line["uid"]
            elif line.get("event") == "free" and line.keys() == {"event", "number"}:
                loaded._free.add(loaded._launched_number(line["number"]))
            elif line.get("event") == "refused" and line.keys() == {"event", "number"}:
                loaded._refused.add(loaded._launched_number(line["number"]))
            elif line.get("event") == "retired" and line.keys() == {"event", "number"}:
                loaded._retired.add(loaded._launched_number(line["number"]))
            elif line.get("event") == "retired" and line.keys() == {"event", "number", "removed"} and line["removed"] is True:
                number = loaded._launched_number(line["number"])
                loaded._retired.add(number)
                loaded._removed.add(number)
            elif line.get("event") == "again" and line.keys() == {"event", "number"}:
                number = loaded._again_number(line["number"])
                loaded._retired.remove(number)
                loaded._removed.remove(number)
            elif line.get("event") == "ended" and line.keys() == {"event", "number"}:
                loaded._ended.add(loaded._known_number(line["number"]))
            elif line.get("event") == "launch" and line.keys() == {"event", "launch", "numbers"}:
                loaded._launches.append(loaded._launch_numbers(line["launch"], line["numbers"]))
            elif line.get("event") == "outcome" and line.keys() == {"event", "launch", "state"}:
                loaded._outcomes[loaded._outcome_launch(line["launch"], line["state"])] = str(line["state"])
            elif line.get("event") == "gone" and line.keys() == {"event", "number"}:
                loaded._credit(loaded._launched_number(line["number"]))
            else:
                raise ValueError("a line of the registry is of no known form")
        return loaded

    def _recorded_endpoint(self, endpoint: object) -> str:
        if self._daemon is not None or not isinstance(endpoint, str) or ENDPOINT.fullmatch(endpoint) is None:
            raise ValueError("a registry records the one endpoint of its run's Docker daemon, once, in its form")
        return endpoint

    def daemon(self) -> str | None:
        """The endpoint of the Docker daemon that the run recorded (failure mode 28), or ``None`` for a registry with no Docker name, or one from before it was
        recorded."""
        return self._daemon

    def _state(self) -> tuple[object, ...]:
        """Everything that the file holds of the run."""
        held = (self.run, self._entries, self._hashes, self._created, self._identities, self._ended, self._free, self._refused)
        return (*held, self._launches, self._outcomes, self._gone_after, self._daemon, self._retired, self._removed, self._projects, self._overrides)

    def require_record(self) -> str:
        """Failure mode 30, the one check before a Docker command of a launch, a read-back, a recreate or a cleanup: the run record reads back as the run holds
        it (every name, mark, retirement and override, and the endpoint of the run's daemon), that endpoint is a local Unix socket and it is the one of this
        process's run context. It gives that endpoint. A registry of this run that recorded none yet records it now, before the command. Anything else raises:
        ``RecordUnread`` for a record that does not read back, ``DaemonChanged`` for another daemon, ``DaemonUnresolved`` for a process that resolved none."""
        with self._lock:
            if self.state.failed:
                raise RecordUnread(self.state, self.state.failed)
            try:
                return self._read_back()
            except DaemonUnresolved, DaemonChanged:
                self.state.fail()
                raise

    def _matches_file(self) -> None:
        """The one read of the registry's file by the run that holds it: it loads back as the run holds it, or ``RecordUnread`` is raised."""
        try:
            if self._unwritten:
                raise RecordUnread(self.state, UNWRITTEN)
            if Registry.load(self.path)._state() != self._state():
                raise RecordUnread(self.state, "the run record does not read back as the run holds it")
        except RecordUnread:
            raise
        except Exception as error:
            raise RecordUnread(self.state, "the run record cannot be read back") from error

    def _read_back(self) -> str:
        self._matches_file()
        here = self.context().endpoint()
        if self._daemon is None:
            if self.loaded:
                # A record from before the endpoint was recorded, taken only on an endpoint that the process's own DOCKER_HOST names (``for_teardown``).
                return here
            self._write({"event": "daemon", "endpoint": here})
            self._daemon = here
        if here != self._daemon:
            raise DaemonChanged("the run's registry records another Docker endpoint than this process's run context")
        return here

    def require_writable(self) -> None:
        """Refuse (``RecordUnread``) a step that would have to write a line after a write of the registry failed."""
        with self._lock:
            if self._unwritten:
                raise RecordUnread(self.state, UNWRITTEN)

    def _unheld(self, entry: Entry) -> None:
        if entry.kind in LAUNCHED_KINDS and any((held.kind, held.name) == (entry.kind, entry.name) for held in self._entries):
            raise ValueError("an entry of the registry holds that launch name already: one name is one entry and one launch's")

    def _project_services(self, project: object, services: object) -> dict[str, dict[str, Any]]:
        if not isinstance(project, str) or self.run not in project or NAME.fullmatch(project) is None or not isinstance(services, dict):
            raise ValueError("a project line names a Compose project of the run and its services")
        for service, held in services.items():
            if not isinstance(service, str) or not isinstance(held, dict) or held.keys() != {"container", "waits"}:
                raise ValueError("a project line gives each service its container and what it waits for")
            name, waits = held["container"], held["waits"]
            if not isinstance(name, str) or NAME.fullmatch(name) is None or not isinstance(waits, list) or not all(isinstance(one, str) for one in waits):
                raise ValueError("a project line gives each service a container name and a list of services")
        return services

    def project(self, project: str, services: Mapping[str, Mapping[str, Any]]) -> None:
        """Record, before the first command of the Compose project ``project``, the effective name of each service's container and what each service brings up
        (failure mode 30). A line that cannot be written raises ``RegistryWriteError``."""
        with self._lock:
            self._refuse_sealed()
            held = {service: {"container": str(one["container"]), "waits": list(one["waits"])} for service, one in services.items()}
            held = self._project_services(project, {**self._projects.get(project, {}), **held})
            self._write({"event": "project", "project": project, "services": held})
            self._projects[project] = held

    def waits_of(self, project: str) -> dict[str, list[str]] | None:
        """What each service of the Compose project ``project`` brings up, or None for a project that was not registered from its files."""
        with self._lock:
            held = self._projects.get(project)
            return None if held is None else {service: list(one["waits"]) for service, one in held.items()}

    def declared_container(self, project: str, service: str) -> str:
        """The effective name of the container that the files of ``project`` give ``service``: the recorded one, or the generated name for a service of a
        project that was not registered from its files."""
        with self._lock:
            held = self._projects.get(project, {}).get(service)
        return generated_container(project, service) if held is None else str(held["container"])

    def _override_number(self, number: object, project: object, service: object, file: object) -> int:
        found = self._launched_number(number)
        entry = self._entries[found - 1]
        if entry.kind != "container" or entry.label != f"{COMPOSE_LABEL}={project}":
            raise ValueError("an override line names a registered container of its project")
        if not isinstance(service, str) or NAME.fullmatch(service) is None or not isinstance(file, str) or FOLDER.fullmatch(file) is None:
            raise ValueError("an override line names a service and the whole path of its file")
        return found

    def name_in_override(self, entry: Entry, project: str, service: str, override: Path) -> None:
        """Make ``entry`` the container of ``service`` of ``project`` (failure mode 31): the Compose override file ``override`` names it, written whole and read
        back, and then the run record holds it with that file. A file or a line that cannot be written, or that does not read back, raises
        ``RegistryWriteError``."""
        self.require(entry)
        file = str(override.absolute())
        try:
            document = yaml.safe_load(override.read_text()) if override.exists() else None
            services = dict(document.get("services") or {}) if isinstance(document, dict) else {}
            services[service] = {**(services.get(service) or {}), "container_name": entry.name}
            replace_file(override, yaml.safe_dump({"services": services}))
        except Exception as error:
            raise RecordUnread(self.state, "the Compose override of a recreate could not be written") from error
        if override_name(override, service) != entry.name:
            raise RecordUnread(self.state, "the Compose override of a recreate does not read back with the new name")
        with self._lock:
            self._refuse_sealed()
            number = self._override_number(entry.number, project, service, file)
            self._write({"event": "override", "number": number, "project": project, "service": service, "file": file})
            self._overrides.setdefault(project, {})[service] = (number, file)

    def overridden(self, project: str, service: str) -> Entry | None:
        """The container that the last recorded override gives ``service`` of ``project``, or None when the service was not recreated."""
        with self._lock:
            held = self._overrides.get(project, {}).get(service)
            return None if held is None else self._entries[held[0] - 1]

    def require_overrides(self, project: str, *, but: str | None = None) -> None:
        """Refuse (``RecordUnread``) unless each Compose override that the record holds for ``project`` still names its recorded container, but that of the
        service ``but``, which a recreate is about to write again: a command of the project reads those files."""
        with self._lock:
            held = {service: (self._entries[number - 1].name, file) for service, (number, file) in self._overrides.get(project, {}).items()}
        for service, (name, file) in held.items():
            if service != but and override_name(Path(file), service) != name:
                raise RecordUnread(self.state, "a Compose override that the run record holds no longer names the recorded container")

    def _checked(self, number: object, kind: object, name: object, label: object) -> Entry:
        if type(number) is not int or number != len(self._entries) + 1 or kind not in KINDS:
            raise ValueError("a registry entry has no known kind or number")
        form = FOLDER if kind in ("folder", HOST_FOLDER) else NAME
        if not isinstance(name, str) or not isinstance(label, str) or form.fullmatch(name) is None or NAME.fullmatch(label) is None:
            raise ValueError("a registry entry's name or label has not the form of one")
        key, equals, value = label.partition("=")
        if self.run not in name or not equals or key not in (RUN_LABEL, COMPOSE_LABEL) or self.run not in value:
            raise ValueError("a registry entry's name and label must hold the run's token")
        if kind == HOST_FOLDER:
            plain = posixpath.normpath(name) == name
            if not plain or self.run not in posixpath.basename(name) or (key, value) != (RUN_LABEL, self.run):
                raise ValueError("a folder on a host is named by its whole plain path, whose last part holds the run's token, with the run label")
        if kind in CLUSTER_KINDS:
            parts = cluster_parts(str(kind), name)
            if parts is None or self.run not in parts[1] or (key, value) != (RUN_LABEL, self.run):
                raise ValueError("a cluster object is named by its namespace and a name that holds the run's token, with the run label")
        return Entry(number, str(kind), name, label)

    def add(self, kind: str, name: str, label: str | None = None) -> Entry:
        """Record the resource and fsync the entry, before the command that makes it. ``label`` is the run label that the resource is made with; by default
        ``surgical-risk.run=<token>``."""
        with self._lock:
            self._refuse_sealed()
            entry = self._checked(len(self._entries) + 1, kind, name, label if label is not None else f"{RUN_LABEL}={self.run}")
            self._unheld(entry)
            if entry.kind in DOCKER_KINDS and self._daemon is None:
                # Failure mode 28: an endpoint that cannot be resolved raises here, so the name is not recorded and nothing launches.
                endpoint = self.context().endpoint()
                self._write({"event": "daemon", "endpoint": endpoint})
                self._daemon = endpoint
            self._write({"event": "add", "number": entry.number, "kind": entry.kind, "name": entry.name, "label": entry.label})
            self._entries.append(entry)
        return entry

    def _write(self, document: dict[str, object]) -> None:
        """Write one line of the registry, under the lock, and read it back. A write that fails, that a stop cuts or that does not read back as that one line
        may leave a part of the line in the file, or nothing: from then on the registry writes nothing, so that no line follows the part, and it is not
        whole."""
        if self._unwritten:
            raise RegistryWriteError(self.state, UNWRITTEN)
        try:
            before = self.path.stat().st_size
            append_line(self.path, document)
            if not last_line_is(self.path, before, document):
                raise OSError("a line of the registry does not read back as it was written")
        except Exception as error:
            self._unwritten = True
            raise RegistryWriteError(self.state, UNWRITTEN) from error
        except BaseException:
            self._unwritten = True
            self.state.fail()
            raise

    def seal(self) -> None:
        """Take no further entry and no further mark: the read-back of a minimal run starts nothing that it would have to sweep."""
        with self._lock:
            self._sealed = True

    def sealed(self) -> bool:
        with self._lock:
            return self._sealed

    @contextlib.contextmanager
    def launching(self, entries: Collection[Entry]) -> Iterator[None]:
        """Rule M4.1(b): hold ``entries`` as open while one launch command that can make them runs; the cleanup removes none of them meanwhile."""
        numbers = [entry.number for entry in entries]
        with self._lock:
            for number in numbers:
                self._open[number] = self._open.get(number, 0) + 1
        try:
            yield
        finally:
            with self._lock:
                for number in numbers:
                    self._open[number] -= 1
                    if not self._open[number]:
                        del self._open[number]

    def open_launch(self, entry: Entry) -> bool:
        """Whether a launch command that can make the entry has not returned yet (``launching``)."""
        with self._lock:
            return entry.number in self._open

    def _retire(self, number: int, *, removed: bool = False) -> None:
        """Write the retirement of entry ``number`` and read it back, under the lock; only then is it retired in the record. A line that cannot be written
        raises ``RegistryWriteError``, again at each later try: the name is spent in this process, so no launch takes it, and nothing was asked of it.
        ``removed`` marks a retirement by the run's own Compose removal, which an approved redeploy may take again (``again``)."""
        if number in self._retired:
            return
        self._spent.add(number)
        self._write({"event": "retired", "number": number, "removed": True} if removed else {"event": "retired", "number": number})
        self._retired.add(number)
        if removed:
            self._removed.add(number)

    def retire(self, entry: Entry, *, removed: bool = False) -> None:
        """Rule M4.1(c) and failure mode 29: the cleanup is about to ask for the removal of the entry's name, so no launch takes that name again; a new creation
        registers a fresh one. ``removed`` is the retirement before a Compose removal of the run's own (a ``down``, the ``rm`` of some services), whose names
        an approved redeploy may take again (``again``, F3 of round 7). A line that cannot be written raises ``RegistryWriteError``."""
        self.require(entry)
        with self._lock:
            self._retire(self._launched_number(entry.number), removed=removed)

    def replacing(self, entries: Collection[Entry]) -> None:
        """Retire the names of ``entries``, the earlier containers of a service that a recreate is about to replace, before its first Docker command (failure
        mode 25). The seal is checked in the same step, so a sealed registry retires nothing and the recreate sends nothing; a line that cannot be written
        raises ``RegistryWriteError``."""
        for entry in entries:
            self.require(entry)
        with self._lock:
            self._refuse_sealed()
            for entry in entries:
                self._retire(self._launched_number(entry.number))

    def _again_number(self, number: object) -> int:
        checked = self._launched_number(number)
        if checked not in self._removed:
            raise ValueError("an again line names a name that a Compose removal of the run retired")
        return checked

    def again(self, entries: Collection[Entry]) -> None:
        """An approved redeploy under names of the run (``admitted_launch.launch_again``) takes each of ``entries`` again: its retirement was written and read
        back before the run's own removal of it, and a fresh read showed it free since. Each line is written and read back before the name counts as in use
        again; the cleanup retires it once more before its removal. A line that cannot be written raises ``RegistryWriteError``; a name whose retirement is not
        written is no redeploy's (``ValueError``)."""
        for entry in entries:
            self.require(entry)
        with self._lock:
            self._refuse_sealed()
            for entry in entries:
                number = self._again_number(entry.number)
                self._write({"event": "again", "number": number})
                self._retired.discard(number)
                self._removed.discard(number)
                self._spent.discard(number)

    def retired(self, entry: Entry) -> bool:
        with self._lock:
            return entry.number in self._retired or entry.number in self._spent

    def removal_retired(self, entry: Entry) -> bool:
        """Whether a Compose removal of the run's own retired ``entry`` (``retire`` with ``removed``), written and read back: an approved redeploy may take it
        again."""
        self.require(entry)
        with self._lock:
            return entry.number in self._removed

    def retirement_recorded(self, entry: Entry) -> bool:
        """Whether the retirement of ``entry`` is written and read back (rule G2 of the Docker step gate): only then is its removal sent."""
        self.require(entry)
        with self._lock:
            return entry.number in self._retired

    def _refuse_sealed(self) -> None:
        if self._sealed:
            raise RegistrySealed("the registry is sealed for the read-back: no resource is added or marked")

    def whole(self) -> bool:
        """Whether every write of the registry succeeded and its file loads back as the run holds it: the same token, entries, hashes, proofs and ended
        creations. A later teardown reads nothing but that file."""
        with self._lock:
            try:
                self._matches_file()
            except RecordUnread:
                return False
            return True

    def _known_number(self, number: object) -> int:
        if type(number) is not int or not 0 < number <= len(self._entries):
            raise ValueError("a line of the registry names no entry")
        return number

    def _launched_number(self, number: object) -> int:
        found = self._known_number(number)
        if self._entries[found - 1].kind not in LAUNCHED_KINDS:
            raise ValueError("only a name of the one launch path is marked free before its launch")
        return found

    def clear(self, entry: Entry) -> None:
        """Record, before its launch, that a read showed the Docker name of ``entry`` free (``admitted_launch.launch``): from here it is the run's to remove
        by its exact name. A write that fails raises ``RegistryWriteError``, so the launch sends nothing."""
        self.require(entry)
        number = self._launched_number(entry.number)
        with self._lock:
            self._refuse_sealed()
            if number in self._free:
                return
            self._write({"event": "free", "number": number})
            self._free.add(number)

    def refuse(self, entry: Entry) -> None:
        """Record that a launch of ``entry`` was refused because no read showed its name free, so nothing was launched under it (failure mode 21). A name
        that the run marked free before is the run's and is not refused. A write that fails raises ``RegistryWriteError``."""
        self.require(entry)
        number = self._launched_number(entry.number)
        with self._lock:
            self._refuse_sealed()
            if number in self._free or number in self._refused:
                return
            self._write({"event": "refused", "number": number})
            self._refused.add(number)

    def _launch_numbers(self, launch: object, numbers: object) -> tuple[int, ...]:
        if type(launch) is not int or launch != len(self._launches) + 1 or not isinstance(numbers, list):
            raise ValueError("a launch line names the next launch and the entries that its command can make")
        return self._once(tuple(self._launched_number(number) for number in numbers))

    @staticmethod
    def _once(numbers: tuple[int, ...]) -> tuple[int, ...]:
        if len(set(numbers)) != len(numbers):
            raise ValueError("a launch names each of its entries once")
        return numbers

    def _outcome_launch(self, launch: object, state: object) -> int:
        if type(launch) is not int or not 0 < launch <= len(self._launches) or launch in self._outcomes or state not in LAUNCH_STATES:
            raise ValueError("an outcome line ends one known launch once, with one of the confirmed states")
        return launch

    def launch_sent(self, entries: Collection[Entry]) -> int:
        """Record, before a launch's command is sent, that it is pending, with the entries that it can make (failure mode 23), and give its number. A line
        that cannot be written raises ``RegistryWriteError``, so the command is not sent; nothing launches once the registry is sealed (``RegistrySealed``)."""
        for entry in entries:
            self.require(entry)
        with self._lock:
            self._refuse_sealed()
            numbers = self._once(tuple(self._launched_number(entry.number) for entry in entries))
            launch = len(self._launches) + 1
            self._write({"event": "launch", "launch": launch, "numbers": list(numbers)})
            self._launches.append(numbers)
        return launch

    def launched(self, entry: Entry) -> bool:
        """Whether a ``launch`` line of the ledger names ``entry``: the run sent a command that could make it (rule a of the group stops: what a run may stop is
        only what its own ledger recorded that it started, by exact name). No outcome is needed, and no read of the engine counts."""
        self.require(entry)
        with self._lock:
            return any(entry.number in numbers for numbers in self._launches)

    def launch_ended(self, launch: int, state: str) -> None:
        """Record the confirmed state ``state`` (``LAUNCH_STATES``) of the launch ``launch`` once its command ended. A write that fails raises
        ``RegistryWriteError`` and the launch stays pending; so does a launch that ends after the seal, which is then read back as unsettled. One exception: a
        registry that takes no further line holds the state ``UNSTARTED`` in memory only, since nothing was sent and the file is not whole in any case."""
        with self._lock:
            number = self._outcome_launch(launch, state)
            if self._sealed:
                return
            if self._unwritten and state == UNSTARTED:
                self._outcomes[number] = state
                return
            self._write({"event": "outcome", "launch": number, "state": state})
            self._outcomes[number] = state

    def _owed(self, number: int) -> list[int]:
        """The launches of entry ``number`` whose outcome line is written and that do not hold its proof of absence yet."""
        return [launch for launch in self._outcomes if number in self._launches[launch - 1] and number not in self._gone_after.get(launch, set())]

    def _credit(self, number: int) -> None:
        """Give the proof of absence of entry ``number`` to each of its launches whose outcome line came before it."""
        for launch in self._owed(number):
            self._gone_after.setdefault(launch, set()).add(number)

    def seen_gone(self, entry: Entry) -> None:
        """Record that a whole, clean read showed the name of ``entry`` there and that a later read proved it absent. It counts only for the launches of the
        entry whose outcome line is written, so nothing is written while none of them ended: a proof from before a launch's outcome settles nothing of it.
        A write that fails raises ``RegistryWriteError`` and the name stays unsettled."""
        self.require(entry)
        number = self._launched_number(entry.number)
        with self._lock:
            if not self._owed(number):
                return
            self._write({"event": "gone", "number": number})
            self._credit(number)

    def _settled(self, launch: int) -> bool:
        state = self._outcomes.get(launch)
        if state in (RETURNED, UNSTARTED):
            return True
        numbers = self._launches[launch - 1]
        # An image tag is kept by design (``KEPT_DOCKER_KINDS``): no read proves it absent, so a lost build of one settles without it.
        return (
            state == LOST
            and bool(numbers)
            and all(self._entries[number - 1].kind in KEPT_DOCKER_KINDS or number in self._gone_after.get(launch, set()) for number in numbers)
        )

    def awaiting(self, entry: Entry) -> bool:
        """Whether a launch of ``entry`` has no outcome line: its command may still run, here or in another process that holds the same file, so nothing of
        it is removed."""
        self.require(entry)
        with self._lock:
            return any(entry.number in numbers and launch not in self._outcomes for launch, numbers in enumerate(self._launches, start=1))

    def returned(self, entry: Entry) -> bool:
        """Whether the last launch of ``entry`` came back with its command's own answer (``RETURNED``). A check that takes a failed command as evidence asks it:
        a lost launch (a client that a signal ended, a deadline, a stop) and a launch with no outcome line are evidence of nothing, whatever the command
        printed."""
        self.require(entry)
        with self._lock:
            launches = [launch for launch, numbers in enumerate(self._launches, start=1) if entry.number in numbers]
            return bool(launches) and self._outcomes.get(launches[-1]) == RETURNED

    def unsettled_launches(self) -> list[int]:
        """The launches that have not ended with a confirmed state (failure mode 23): pending, or lost with a name that was not seen and then proved absent.
        While one is there, the cleanup is inconclusive."""
        with self._lock:
            return [launch for launch in range(1, len(self._launches) + 1) if not self._settled(launch)]

    def unsettled(self, entry: Entry) -> bool:
        """Whether the name of ``entry`` belongs to a launch that is not settled and that holds no proof of its absence after its outcome line."""
        self.require(entry)
        with self._lock:
            return any(
                entry.number in numbers and not self._settled(launch) and entry.number not in self._gone_after.get(launch, set())
                for launch, numbers in enumerate(self._launches, start=1)
            )

    def refused(self, entry: Entry) -> bool:
        """Whether the last launch of ``entry`` was refused, so the run launched nothing under its name: refused and never marked free."""
        self.require(entry)
        with self._lock:
            return entry.number in self._refused and entry.number not in self._free

    def cleared(self, entry: Entry) -> bool:
        """Whether the name of ``entry`` (a Docker name, or a probe pod's) was marked free before a launch of the run (design M4)."""
        self.require(entry)
        with self._lock:
            return entry.number in self._free

    def _reference_number(self, number: object, value: object) -> int:
        if type(number) is not int or not 0 < number <= len(self._entries) or self._entries[number - 1].kind not in REFERENCE_KINDS:
            raise ValueError("a hash is recorded only for a registered branch or tag")
        if not isinstance(value, str) or HASH.fullmatch(value) is None:
            raise ValueError("a hash is 64 lower case hexadecimal digits")
        return number

    @property
    def gated(self) -> bool:
        return self._gated

    def require_gate(self) -> None:
        """Make the registry a gated run's: from here it takes a settlement only from the gate. There is no way back."""
        self._gated = True

    def _settles(self) -> None:
        if self._gated and not _from_gate():
            raise GateRefused(SETTLED_BESIDE_GATE)

    def confirm(self, entry: Entry, value: str) -> None:
        """Record the hash that an answer of Nessie gave the reference after the run's own step on it (a creation, a merge or a commit)."""
        self._settles()
        self.require(entry)
        number = self._reference_number(entry.number, value)
        with self._lock:
            self._write({"event": "hash", "number": number, "hash": value})
            self._hashes[number] = value

    def _creation_number(self, number: object, version: object, identity: object = None) -> int:
        found = self._known_number(number)
        kind = self._entries[found - 1].kind
        if kind in REFERENCE_KINDS:
            raise ValueError("a branch or tag is proved by the hash that Nessie answered for it")
        if kind in CLUSTER_KINDS:
            raise ValueError("a cluster object is proved by the UID that its create answered")
        if kind == DAGSTER_LAUNCH:
            raise ValueError("a Dagster launch is resolved by the run, never proved as created")
        if (kind == OBJECT) is (version is None):
            raise ValueError("a probe object, and nothing else, is proved with the version ID that its write returned")
        if version is not None and not names_a_version(version):
            raise ValueError("a version ID is the one that a write to a versioned bucket returned")
        if identity is not None and (kind not in ("folder", HOST_FOLDER) or not isinstance(identity, str) or IDENTITY.fullmatch(identity) is None):
            raise ValueError("only a folder has an identity, and it is the device and the inode number that its own create made")
        if identity is None and kind == HOST_FOLDER:
            raise ValueError("a folder on a host is proved with the identity that its own create read")
        return found

    def created(self, entry: Entry, version: str | None = None, *, identity: str | None = None) -> None:
        """Record the proof that a command of the run made the entry's resource: from here, and only from here, it is the run's to remove. ``version`` is the
        version ID that the write of a probe object returned. A branch or tag is proved by ``confirm`` instead. ``identity`` is the device and the inode number
        (``"<device>:<inode>"``) of the directory that the run's own exclusive create made, read right after it: a folder on a host needs it, and a folder on
        this computer is removed only with it."""
        self._settles()
        self._record_created(entry, version, identity=identity)

    def _record_created(self, entry: Entry, version: str | None = None, *, identity: str | None = None) -> None:
        """``created`` for this module's own proofs: a folder that ``mkdir`` made, a container that the engine's labels prove."""
        self.require(entry)
        number = self._creation_number(entry.number, version, identity)
        line: dict[str, object] = {"event": "created", "number": number}
        if version is not None:
            line["version"] = version
        if identity is not None:
            line["identity"] = identity
        with self._lock:
            self._write(line)
            self._created[number] = version
            if identity is not None:
                self._identities[number] = identity

    def identity_of(self, entry: Entry) -> str | None:
        """The identity that the proof of the run's folder holds, or ``None`` when the proof holds none or there is no proof."""
        self.require(entry)
        return self._identities.get(entry.number)

    def _uid_number(self, number: object, uid: object) -> int:
        found = self._known_number(number)
        if self._entries[found - 1].kind not in CLUSTER_KINDS or not isinstance(uid, str) or UID.fullmatch(uid) is None:
            raise ValueError("a UID is recorded only for a registered cluster object, in its form")
        return found

    def created_in_cluster(self, entry: Entry, uid: str) -> None:
        """Record the proof that the run's create made the cluster object: the UID that the create answered. ``cluster_created`` checks that answer first."""
        self.require(entry)
        number = self._uid_number(entry.number, uid)
        with self._lock:
            self._write({"event": "uid", "number": number, "uid": uid})
            self._created[number] = uid

    def uid_of(self, entry: Entry) -> str | None:
        """The UID that the create of the run's cluster object answered, or ``None`` with no proof of such a create."""
        self.require(entry)
        return self._created.get(entry.number) if entry.kind in CLUSTER_KINDS else None

    def end_creation(self, entry: Entry, code: int, *, lost: int | None = None) -> None:
        """Record that the entry's create command came back with its own answer, the exit code ``code``, which proves no creation of the run's: the read-back
        judges the entry by its listing. The marks stay: an exit code alone does not prove that Docker refused the create (a container that Docker made can
        still fail to start, exit 125), so the teardown's read of the run's label on the exact name still proves what the create made, and the run removes
        it (``Cleaner.prove``). A ``code`` that is no answer (``lost_answer``) ends nothing, so the entry stays pending. A runner never calls this after a
        timeout or a stop."""
        self._settles()
        self._record_ended(entry, code, lost=lost)

    def _record_ended(self, entry: Entry, code: int, *, lost: int | None = None) -> None:
        self.require(entry)
        if lost_answer(code, lost):
            return
        with self._lock:
            self._write({"event": "ended", "number": entry.number})
            self._ended.add(entry.number)

    def one_off_returned(self, entry: Entry, code: int, *, lost: int | None = None) -> None:
        """Record what the return of a one-off container, which Docker removes when it exits, says of it: exit 0 proves that the engine made it. Another exit
        of its own ends the creation but keeps the marks (``end_creation``): Docker can make a container and then fail to start it, so only the teardown's
        read of the run's label on the exact name (``owner_shown``) settles it. A signal exit, and ``lost``, the exit of a lost connection to a host, say
        nothing: the entry stays pending."""
        self._settles()
        if code == 0:
            self._record_created(entry)
        else:
            self._record_ended(entry, code, lost=lost)

    def sending(self, *entries: Entry) -> Callable[[], None]:
        """Mark, before a command is sent whose creations only the engine's labels can prove, the entries that this command can create. Give back the undo of
        this mark, for a command whose process never started: each call marks with a token of its own, and its undo takes back only that token, so the mark
        of another launch of the same entry stays."""
        for entry in entries:
            self.require(entry)
        token = object()
        with self._lock:
            self._refuse_sealed()
            for entry in entries:
                self._sent.setdefault(entry.number, set()).add(token)

        def undo() -> None:
            with self._lock:
                for entry in entries:
                    tokens = self._sent.get(entry.number, set())
                    tokens.discard(token)
                    if not tokens:
                        self._sent.pop(entry.number, None)

        return undo

    def sent(self, entry: Entry) -> bool:
        self.require(entry)
        with self._lock:
            return bool(self._sent.get(entry.number))

    def ended(self, entry: Entry) -> bool:
        self.require(entry)
        return entry.number in self._ended

    def owns(self, entry: Entry) -> bool:
        """Whether a proof of the entry's creation is written: without one the run removes nothing under its name."""
        self.require(entry)
        return entry.number in (self._hashes if entry.kind in REFERENCE_KINDS else self._created) or entry.number in self._free

    def version_of(self, entry: Entry) -> str | None:
        """The version ID that the write of the run's probe object returned, or ``None`` with no proof of such a write."""
        self.require(entry)
        return self._created.get(entry.number)

    def references_go_with(self, catalog: Entry) -> None:
        """Note that the run's references are held by its own Nessie in the volume ``catalog``: they go with it."""
        self.require(catalog)
        self._catalog = catalog

    def unresolved(self) -> list[Entry]:
        """The pending entries: each may or may not be there, and the run can neither remove it nor call it gone. An entry whose launch is still open
        (rule M4.1(b)), or whose launch is not settled (failure mode 23), is one of them: possibly left behind."""
        return [
            entry
            for entry in self._entries
            if self.open_launch(entry)
            or self.unsettled(entry)
            or not (
                entry.kind in KEPT_DOCKER_KINDS
                or self.owns(entry)
                or self.ended(entry)
                or self.refused(entry)
                or (self._catalog is not None and entry.kind in REFERENCE_KINDS)
            )
        ]

    def hash_of(self, entry: Entry) -> str | None:
        self.require(entry)
        return self._hashes.get(entry.number)

    def require(self, entry: Entry) -> None:
        """Refuse anything but an entry of this registry, by identity."""
        if not isinstance(entry, Entry) or not (0 < entry.number <= len(self._entries) and self._entries[entry.number - 1] is entry):
            raise ValueError("only an entry of this run's registry can be used")

    def entries(self, *kinds: str) -> list[Entry]:
        return [entry for entry in self._entries if not kinds or entry.kind in kinds]

    def observe(self, entry: Entry, *, left: bool) -> None:
        """Note what the authority of a folder entry said of it: the local disk for a folder of this computer, the host's adapter or the host's own check for
        a folder on a host. The report of what a run leaves (``surviving_folders``) takes this answer and never asks the local disk about a folder on a host."""
        self.require(entry)
        if entry.kind not in FOLDER_KINDS:
            raise ValueError("only a folder is observed")
        with self._lock:
            self._seen[entry.number] = left
            self.noted += 1

    def surviving_folders(self, keep: Collection[Entry] = ()) -> list[str]:
        """The name of every folder entry (a folder of this computer or on a host), pending or proved, that is not in ``keep`` and that its authority did not
        say is gone: what the last observation of the entry says (``observe``); with none, a folder of this computer is read on the local disk
        (``proven_absent``) and a folder on a host is named, because nothing here can ask the host. What the cleanup removed is gone; the rest is for the owner
        to remove by hand, whatever the reason. Nothing here removes anything."""
        found = []
        for entry in self._entries:
            if entry.kind not in FOLDER_KINDS or entry in keep or self.staging_for_kept(entry, keep):
                continue
            seen = self._seen.get(entry.number)
            if seen is None:
                seen = not (self.local(entry) and proven_absent(Path(entry.name)))
            if seen:
                found.append(entry.name)
        return found

    def staging_for_kept(self, entry: Entry, keep: Collection[Entry]) -> bool:
        """Whether ``entry`` is the run's staging folder of a directory in which a kept folder stays: it stays with that folder and is not named."""
        if entry.kind != "folder" or Path(entry.name).name != f"{STAGING}{self.run}":
            return False
        return any(other.kind == "folder" and Path(other.name).parent == Path(entry.name).parent for other in keep)

    def refresh_local(self) -> None:
        """Observe again, on the local disk, each folder that this run's own placement admitted: one that a removal outside the cleaner took is gone."""
        for entry in self._entries:
            if self.local(entry):
                self.observe(entry, left=not proven_absent(Path(entry.name)))

    def local(self, entry: Entry) -> bool:
        """Whether the local disk is the authority of a folder entry: a folder of this computer that the placement of this registry's own run admitted when
        it made it here. A folder on a host, a folder that the run did not place and a folder of a registry that was loaded have no answer but their
        observation: until their authority says that they are gone, they are named."""
        return entry.kind == "folder" and not self.loaded and self.placement is not None and Path(entry.name) in self.placement.added

    def unsettle(self, entry: Entry) -> None:
        """Note that the teardown or the read-back could not confirm the container of ``entry`` gone, so the run keeps its folders and its read-back fails."""
        self.require(entry)
        with self._lock:
            self._not_gone.add(entry.number)

    def not_gone(self) -> list[Entry]:
        """The containers that were not confirmed gone (``unsettle``)."""
        return [entry for entry in self._entries if entry.number in self._not_gone]


def launch_name(run: Registry | str, stem: str) -> str:
    """A launch-unique name (design M4): ``stem``, the run's token (of its registry, or the token itself) and a fresh random suffix, so no earlier launch of
    the run, and no run before it, used it."""
    token = run if isinstance(run, str) else run.run
    if RUN_HEX.fullmatch(token) is None:
        raise ValueError("the run's token is lower case hexadecimal digits")
    return f"{stem}-{token}-{secrets.token_hex(SUFFIX_BYTES)}"


def lost_answer(code: int, lost: int | None = None) -> bool:
    """Whether the exit code of a create command says nothing of what it did: a signal ended its client (a negative code), its client passed its deadline
    (``tool_reply.passed_deadline``), or it is ``lost``."""
    return code < 0 or passed_deadline(code) or code == lost


def cluster_parts(kind: str, name: str) -> tuple[str, str] | None:
    """The namespace (empty for a namespace itself) and the object name of a registered cluster name, or ``None`` when it has not that form."""
    if kind == NAMESPACE_KIND:
        namespace, short = "", name
    else:
        namespace, slash, short = name.partition("/")
        if not slash or CLUSTER_NAMESPACE.fullmatch(namespace) is None:
            return None
    form = CLUSTER_NAMESPACE if kind == NAMESPACE_KIND else CLUSTER_NAME
    return (namespace, short) if form.fullmatch(short) else None


def whole_list(document: object) -> list[Any] | None:
    """The items of a cluster list (``kubectl get ... --output json``), or ``None`` when the document is not one whole list: of kind ``List``, with its
    metadata an object, no continue token and no count of remaining items, so that no item of the answer is still to come."""
    items = document.get("items") if isinstance(document, dict) else None
    if not isinstance(document, dict) or document.get("kind") != "List" or not isinstance(items, list):
        return None
    metadata = document.get("metadata")
    if not isinstance(metadata, dict) or metadata.get("continue", "") != "" or "remainingItemCount" in metadata:
        return None
    return items


def cluster_metadata(item: object) -> dict[str, Any] | None:
    """The name, namespace (empty when it has none), UID and labels of one object as the cluster writes it, or ``None`` when it has not that form."""
    metadata = item.get("metadata") if isinstance(item, dict) else None
    if not isinstance(metadata, dict):
        return None
    name, namespace, uid, labels = metadata.get("name"), metadata.get("namespace", ""), metadata.get("uid"), metadata.get("labels", {})
    if not (isinstance(name, str) and isinstance(namespace, str) and isinstance(uid, str) and UID.fullmatch(uid) and isinstance(labels, dict)):
        return None
    return {"name": name, "namespace": namespace, "uid": uid, "labels": labels}


def cluster_asked(kind: str, namespace: str | None, name: str | None = None) -> Asked:
    """The request for objects of the cluster kind ``kind`` as the one shared reader binds a reply to it (``scripts.stack.groups_k3s.Asked``)."""
    object_kind, version = CLUSTER_TYPES[kind]
    return Asked(object_kind, version, CLUSTER_COLLECTIONS[kind][1], namespace, name)


def cluster_created(registry: Registry, entry: Entry, code: int, out: str) -> bool:
    """Record the proof of a cluster object's create from the answer of that create command (``kubectl create ... --output json``): only for exit 0 and one
    object that the shared reader binds to the create (``bound_object``: the entry's kind and exact API version, namespace and name) with the run label and a
    UID. Any other answer proves nothing and leaves the entry pending. Return whether the object is proved."""
    registry.require(entry)
    parts = cluster_parts(entry.kind, entry.name) if entry.kind in CLUSTER_KINDS else None
    if parts is None:
        raise ValueError("only a registered cluster object is proved by the answer of its create")
    document = strict_document(out) if code == 0 else None
    found = cluster_metadata(document) if bound_object(document, cluster_asked(entry.kind, *parts)) else None
    key, value = labels_of(entry)
    if found is None or (found["namespace"], found["name"]) != parts or found["labels"].get(key) != value:
        return False
    registry.created_in_cluster(entry, found["uid"])
    return True


def listed_names(kind: str, code: int, out: str) -> list[str] | None:
    """The names of a listing of ``kind``, or ``None`` when it is no answer: a command that did not exit 0, a listing whose last line has no line break (a
    reply cut there), a non-blank line that is not one name in the listing's own form (``LISTED_NAME``), or a name twice. An image without a name
    (``<none>``) names nothing and may be listed more than once. An empty listing is one with no names."""
    if code != 0:
        return None
    # Lines end at a newline only: str.splitlines would also end one at a vertical tab or a form feed and so turn one line of another form into two names.
    lines = output_lines(out) if out else []
    if lines is None:
        return None
    names = [line.strip(" \r") for line in lines if line.strip(" \r")]
    named = [name for name in names if "<none>" not in name]
    return names if all(LISTED_NAME[kind].fullmatch(name) for name in names) and len(set(named)) == len(named) else None


def names_unused(docker: Docker, run: str) -> bool:
    """Whether none of the names that the run ``run`` gives its containers, volumes, networks and images is there: each holds the run's token, and each kind's
    whole listing succeeds and shows no name that holds it. A listing that fails is no answer."""
    for kind, (words, form) in LISTINGS.items():
        try:
            code, out = docker([*words, "--format", form])
        except NO_ANSWER:
            return False
        names = listed_names(kind, code, out)
        if names is None or any(run in name for name in names):
            return False
    return True


def generated_container(project: str, service: str) -> str:
    """The name that Compose gives the one container of ``service`` of ``project`` when the service names none."""
    return f"{project}-{service}-1"


def refuse_extends(definition: Mapping[str, Any] | None) -> None:
    if "extends" in (definition or {}):
        raise ValueError("a service of the Compose files extends another, so its own declaration does not say what it mounts, brings up or is named")


def effective_container(project: str, service: str, definition: Mapping[str, Any] | None) -> str:
    """The effective name of the container of ``service`` of ``project`` (failure mode 32): the ``container_name`` that its declaration gives it, else the
    generated name. A declaration that does not decide one name (a setting in the name, more than one container, ``extends``) is a ``ValueError``."""
    declared = definition or {}
    refuse_extends(declared)
    deploy = declared.get("deploy") or {}
    for count in (declared.get("scale", 1), deploy.get("replicas", 1) if isinstance(deploy, Mapping) else None):
        if type(count) is not int or count not in (0, 1):
            raise ValueError("a service of the Compose files can have more than one container, so no one name is its container's")
    if "container_name" not in declared:
        return generated_container(project, service)
    name = declared["container_name"]
    if not isinstance(name, str) or LISTED_NAME["container"].fullmatch(name) is None:
        raise ValueError("a service of the Compose files gives its container a name that the files do not decide")
    return name


def effective_containers(project: str, definitions: Mapping[str, Any], services: Collection[str]) -> dict[str, str]:
    """The effective container name of each service that an ``up`` of ``services`` of ``project`` can start, by service, as ``definitions`` declare them: the
    one resolver of every launch path and every runner (failure mode 32). A service that is not declared and two services of one name are a ``ValueError``."""
    waits = {name: waited_for(definition or {}) for name, definition in definitions.items()}
    try:
        started = started_with(waits, services)
        names = {service: effective_container(project, service, definitions[service]) for service in started}
    except KeyError:
        raise ValueError("a service of the project's start is not declared in its Compose files") from None
    if len(set(names.values())) != len(names):
        raise ValueError("two services of the Compose files give their containers one name")
    return names


def service_definitions(directory: Path) -> dict[str, Any]:
    """The services of the Compose project of the folder ``directory``, as its service files declare them. A service that extends another is refused."""
    definitions: dict[str, Any] = {}
    for path in sorted((directory / "services").glob("*.yml")):
        for name, definition in yaml.safe_load(path.read_text())["services"].items():
            refuse_extends(definition)
            definitions[name] = definition
    return definitions


def replace_file(path: Path, text: str) -> None:
    """Put ``text`` in the place of the run's own file ``path`` in one step (``data_cache.replace_file``): it is written beside it, fsynced, renamed over it
    and the folder is fsynced."""
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(SUFFIX_BYTES)}")
    try:
        with data_cache.open_file(temporary, "x", encoding="utf-8") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        data_cache.replace_file(temporary, path)
    finally:
        data_cache.remove_own(temporary)
    folder = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(folder)
    finally:
        os.close(folder)


def override_name(path: Path, service: str) -> str | None:
    """The ``container_name`` that the Compose override file ``path`` gives ``service``, or None for a file that cannot be read or that gives it none."""
    try:
        document = yaml.safe_load(path.read_text())
    except OSError, ValueError, yaml.YAMLError:
        return None
    services = document.get("services") if isinstance(document, dict) else None
    declared = services.get(service) if isinstance(services, dict) else None
    name = declared.get("container_name") if isinstance(declared, dict) else None
    return name if isinstance(name, str) else None


def compose_resources(definitions: Mapping[str, Any], project: str, services: Collection[str]) -> set[tuple[str, str]]:
    """The networks and named volumes that a command of the Compose project ``project`` can create for ``services``: the project's default network, the
    project's networks that they join and the named volumes that they mount. A mount whose source is a path or a setting is a folder of the computer."""
    made = {("network", f"{project}_default")}
    made |= {("network", f"{project}_{network}") for service in services for network in definitions[service].get("networks") or []}
    mounted = [str(mount).split(":")[0] for service in services for mount in definitions[service].get("volumes") or []]
    return made | {("volume", f"{project}_{source}") for source in mounted if not source.startswith(("/", ".", "$", "~"))}


def volume_names(docker: Docker) -> frozenset[str] | None:
    """The name of every volume of the engine, whatever its labels, or ``None`` when the whole listing gives no answer."""
    words, form = LISTINGS["volume"]
    try:
        code, out = docker([*words, "--format", form])
    except NO_ANSWER:
        return None
    names = listed_names("volume", code, out)
    return None if names is None else frozenset(names)


def waited_for(definition: Mapping[str, Any]) -> list[str]:
    """The services that an ``up`` of the service of ``definition`` also brings up, as the service declares them: what it waits for (``depends_on``), what it
    links, the service whose volumes it takes and the service whose network, IPC or process namespace it joins."""
    names = [str(name) for name in definition.get("depends_on") or []]
    names += [str(link).split(":")[0] for link in definition.get("links") or []]
    names += [str(source).split(":")[0] for source in definition.get("volumes_from") or [] if not str(source).startswith("container:")]
    modes = [str(definition.get(key) or "") for key in ("network_mode", "ipc", "pid")]
    names += [mode.removeprefix("service:") for mode in modes if mode.startswith("service:")]
    return list(dict.fromkeys(names))


def started_with(waits: Mapping[str, Sequence[str]], services: Collection[str]) -> list[str]:
    """Every service whose container an ``up`` of ``services`` can start: ``services`` themselves, then each one that they wait for, directly or through
    another, by ``waits``, the services that each service brings up (``waited_for``). A service that ``waits`` does not hold is a ``KeyError``."""
    named = list(dict.fromkeys(services))
    found = set(named)
    pending = list(named)
    while pending:
        new = set(waits[pending.pop()]) - found
        found |= new
        pending.extend(new)
    return [*named, *sorted(found - set(named))]


def sending_services(
    registry: Registry,
    definitions: dict[str, Any],
    project: str,
    services: Collection[str],
    *,
    containers: Collection[str] | None = None,
    one_off: bool = False,
) -> Callable[[], None]:
    """Mark, before a command of the Compose project ``project`` is sent, the registered resources that it can create, as ``definitions``, the services of its
    Compose files, declare them: for ``services`` and each one that they wait for (``waited_for``), the named volumes that those mount, the project's
    default network and the project's networks that they join. The containers are ``containers`` by name when the caller names them; else, for the ``up``,
    the container of each of these services, and for a ``run --no-deps`` (``one_off``) none."""
    waits = {name: waited_for(definition or {}) for name, definition in definitions.items()}
    wanted = set(services) if one_off else set(started_with(waits, services))
    if containers is None:
        containers = [] if one_off else list(effective_containers(project, definitions, services).values())
    made = compose_resources(definitions, project, wanted) | {("container", name) for name in containers}
    label = f"{COMPOSE_LABEL}={project}"
    return registry.sending(*[entry for entry in registry.entries(*DOCKER_KINDS) if (entry.kind, entry.name) in made and entry.label == label])


def sending_compose(registry: Registry, directory: Path, project: str, services: Collection[str], *, one_off: bool = False) -> Callable[[], None]:
    """``sending_services`` for the Compose project ``project`` of the folder ``directory``, whose service files declare its services: for the ``up`` of
    ``services``, the containers of these services and of each one that they wait for, the named volumes that those mount and the project's network. A
    ``run --no-deps`` (``one_off``) makes no registered container: only the named volumes of its service and the network."""
    return sending_services(registry, service_definitions(directory), project, services, one_off=one_off)


def names_a_version(value: object) -> bool:
    """Whether ``value`` is the ID of one version of an object."""
    return isinstance(value, str) and value not in NO_VERSIONS and VERSION.fullmatch(value) is not None


def listed_versions(document: Mapping[str, Any], key: str) -> dict[str, bool] | None:
    """The versions of exactly ``key`` in S3's page of versions ``document``, each with whether it is a delete marker, or ``None`` when the page is not whole:
    each version has its key and its ID, and no version is named twice, in one list or as an object and as a marker."""
    found: dict[tuple[str, str], bool] = {}
    for part, marker in (("Versions", False), ("DeleteMarkers", True)):
        listed = document.get(part, [])
        if not isinstance(listed, list):
            return None
        for item in listed:
            if not isinstance(item, dict) or not isinstance(item.get("Key"), str) or not names_a_version(item.get("VersionId")):
                return None
            version = (item["Key"], item["VersionId"])
            if version in found:
                return None
            found[version] = marker
    return {version: marker for (name, version), marker in found.items() if name == key}


def labels_of(entry: Entry) -> tuple[str, str]:
    key, _, value = entry.label.partition("=")
    return key, value


def names_entry(entry: Entry, document: object) -> bool:
    """Whether the engine's reply to ``OWNER_FORMAT`` names exactly the entry's resource (a container's name with its leading "/", one of an image's tags,
    a volume's or a network's name) and carries the entry's label: a reply of another resource, or a label alone, is no proof of the entry's. The check is
    the gate's one identity check (``proven_gate.identified``, rule G4)."""
    from tests.fast import proven_gate

    label = dict([labels_of(entry)])
    if entry.kind == "image":
        return proven_gate.identified(document, {}, label, holding={"Tags": entry.name})
    return proven_gate.identified(document, {"Name": f"/{entry.name}" if entry.kind == "container" else entry.name}, label)


def kept_registry(runs: Path, slug: str, token: str) -> Registry:
    """The registry of the one earlier run of the runner with the record slug ``slug`` whose token is ``token``, under the folder of runs ``runs``, for the
    later teardown of what that run kept. A registry that cannot be read counts for no run; none, or more than one, is a ``LookupError``. The state of the
    registry, and of the run that joins it, is on the endpoint that the registry records (failure mode 28, ``RunContext.for_teardown``); a registry of Docker
    names that records none is a ``DaemonUnknown``, which is a ``LookupError`` too."""
    found = []
    for path in sorted(runs.glob(f"*_{slug}_*/{REGISTRY_FILE}")):
        try:
            loaded = Registry.load(path)
        except OSError, ValueError:
            continue
        if loaded.run == token:
            found.append(loaded)
    if len(found) != 1:
        raise LookupError("not exactly one registry of a run of the runner holds the token")
    if data_cache.ACTIVE and all(found[0] is not each for each in data_cache.ACTIVE[-1].found):
        # The run's report names the folders of a registry that it found, whatever fails after this.
        data_cache.ACTIVE[-1].found.append(found[0])
    found[0].state.context = CONTEXT.for_teardown(found[0])
    return found[0]


def inspect_words(kind: str, name: str) -> list[str]:
    """The inspect of ``name`` by its kind's own subcommand (``container inspect``, ``volume inspect``, ...), which answers only for a resource of that kind,
    with the labels as one JSON object (``LABEL_FORMAT``)."""
    return [kind, "inspect", "--format", LABEL_FORMAT[kind], name]


def owner_words(kind: str, name: str) -> list[str]:
    """``inspect_words`` with the resource's own name beside its labels (``OWNER_FORMAT``): the read that proves an owner (``owner_shown``)."""
    return [kind, "inspect", "--format", OWNER_FORMAT[kind], name]


def listing_words(kind: str, name: str) -> list[str]:
    """The listing of ``kind`` filtered to ``name`` (``ls -a`` of the exact name; an image by its reference)."""
    words, form = LISTINGS[kind]
    wanted = f"reference={name}" if kind == "image" else f"name=^/{name}$" if kind == "container" else f"name={name}"
    return [*words, "--filter", wanted, "--format", form]


def pod_free(read: Reader, name: str) -> bool | None:
    """Lead answer Q3 c, the one test that the pod name ``name`` (``namespace/name``) is free before its launch, through ``read``, a reader of ``kubectl``
    words that gives standard error apart: ``True`` only when the get of that exact name and namespace exits 1 with nothing on standard output and
    Kubernetes' exact NotFound form of that name on standard error, and the exact-name listing of the namespace (the API's raw list with a field selector)
    exits 0 with nothing on standard error and is one whole, empty list of pods (``list_problem``). ``False`` (taken) when the get shows the pod or the
    listing has a row. ``None`` (no answer) for anything else."""
    parts = cluster_parts("pod", name)
    if parts is None:
        raise ValueError("a pod name is its namespace and its name")
    namespace, short = parts
    code, out, err = read(["get", "pod", short, "--namespace", namespace, "--output", "json"])
    if code == 0 or out.strip():
        return False
    if code != 1 or err != f'Error from server (NotFound): pods "{short}" not found\n':
        return None
    code, out, err = read(["get", "--raw", f"/api/v1/namespaces/{namespace}/pods?{urlencode({'fieldSelector': f'metadata.name={short}'})}"])
    document = strict_document(out) if code == 0 and not err else None
    if not isinstance(document, dict) or list_problem(document, cluster_asked("pod", namespace, short)) is not None:
        return None
    return not document["items"]


def name_free(read: Reader, kind: str, name: str) -> bool | None:
    """Lead rule E6(1), the one test that a name is free before a launch under it: ``True`` only when the inspect shows nothing of ``name`` and the deciding
    exact-name listing exits 0 with a whole, empty reply and no error text. The inspect's error text never decides, so Docker's missing-name diagnostic
    ("No such container") is no obstacle. ``False`` (taken) when any read shows the name in any form: an inspect that exits 0 or prints anything, also
    beside an error text, or a listed row; a launch never reads again after that. ``None`` (no answer) for anything else: a listing that fails, is cut or
    wrote an error text. A read that cannot run raises its own error. A pod name is read by its own test (``pod_free``)."""
    if kind in LAUNCHED_CLUSTER_KINDS:
        return pod_free(read, name)
    code, out, _ = read(inspect_words(kind, name))
    if code == 0 or out.strip():
        return False
    code, out, err = read(listing_words(kind, name))
    if code == 0 and out.strip():
        return False
    if code != 0 or out or err:
        return None
    return True


NOT_WHOLE = object()


def whole_labels(out: str) -> dict[str, str] | None | object:
    """The labels in the reply of an inspect with ``LABEL_FORMAT`` (``--format {{json .Labels}}``), taken only whole: one line that ends with its line break,
    which is one strict JSON document (no key twice, no number that JSON lacks) and is an object of text values, or ``null`` for none (``None``). Anything
    else is ``NOT_WHOLE``."""
    if not out.endswith("\n") or "\n" in out[:-1]:
        return NOT_WHOLE
    if out[:-1] == "null":
        return None
    document = strict_document(out[:-1])
    if isinstance(document, dict) and all(isinstance(value, str) for value in document.values()):
        return document
    return NOT_WHOLE


def present_labels(read: Reader, kind: str, name: str) -> dict[str, str] | None:
    """The one test that a resource of ``kind`` is there, with its labels, or proved absent (failure mode 22). The labels are given (an empty object for a
    resource with none) only when its inspect exits 0 with no error text and a whole reply (``whole_labels``) and the whole, clean listing of the name names
    it (for an image, it and nothing else). ``None`` only when the inspect shows nothing of the name (its error text, Docker's missing-name diagnostic, never
    decides) and the exact-name listing exits 0 with a whole, empty reply and no error text, as ``name_free`` reads a free name. Any other reply raises
    ``ValueError``: an unreadable label or a failed listing is no proof of either."""
    code, out, err = read(inspect_words(kind, name))
    if code != 0 and not out.strip():
        if read(listing_words(kind, name)) != (0, "", ""):
            raise ValueError("no whole, clean listing showed the resource absent")
        return None
    labels = whole_labels(out) if code == 0 and not err else NOT_WHOLE
    if labels is NOT_WHOLE:
        raise ValueError("the label reply of the resource is not whole")
    code, listed, err = read(listing_words(kind, name))
    names = listed_names(kind, code, listed)
    # An image is listed by its exact reference, so its whole answer is that name alone; a volume's or a network's name filter also matches longer names.
    if err or names is None or (names != [name] if kind == "image" else name not in names):
        raise ValueError("no whole, clean listing showed the resource there")
    return labels or {}  # type: ignore[return-value]


# A name that Docker could also read as the start of a resource ID: no inspect of it shows that resource by that name.
ID_PREFIX = re.compile(r"[0-9a-f]+")


def owner_shown(entry: Entry, code: int, out: str, err: str) -> bool:
    """Lead rule E6(2), the one proof that the run owns the Docker resource of ``entry``: the reply of its inspect (``owner_words``) exits 0, wrote no
    error text, and is whole (one strict JSON object on one line that ends with its line break, with no carriage return) with exactly the entry's name and
    the run's label (``names_entry``): a reply of another resource, or a label alone, proves nothing. The kind's own subcommand fixes the type and the exact
    registered name is its only argument; a name that Docker could read as an ID prefix (hex only) proves nothing. A listing alone never proves an owner.
    Anything else keeps the mark and removes nothing."""
    if code != 0 or err or ID_PREFIX.fullmatch(entry.name):
        return False
    return names_entry(entry, strict_document(whole_line(out)))


def on_recorded_daemon[Call: Callable[..., Any]](registry: Registry, call: Call) -> Call:
    """``call``, one Docker command of ``registry``'s cleanup by an adapter that is not the gate's, which first reads the run record back
    (``Registry.require_record``). Such an adapter sends to the daemon of this process, so a record that refuses, or that is on another daemon, sends nothing
    and is no answer (``RecordRefused``)."""

    def checked(*arguments: Any) -> Any:
        try:
            if registry.require_record() != CONTEXT.endpoint():
                raise DaemonChanged("the run's registry is on another Docker daemon than this process")
        except (RegistryWriteError, DaemonUnresolved, DaemonChanged) as error:
            raise RecordRefused("the run record does not allow a Docker command") from error
        return call(*arguments)

    return cast(Call, checked)


class Cleaner:
    """The one shared removal of a run's resources. ``docker`` runs one Docker command and gives its exit code and standard output; ``nessie`` is the catalog
    that holds the run's references, when it has any. ``own_catalog`` is the registered volume that holds the catalog of the run's own project: its references
    go with it, so they are read back by that volume's listing; when the volume is kept, each of them must be named as kept too. ``objects`` reaches the
    run's registered objects of a bucket, when it has any: ``held(name)`` says whether the object of that exact key may be there, or ``None`` when that
    cannot be told, and ``delete(name)`` whether the deletion of the version that the run's write returned succeeded. ``topics`` is the broker that holds
    the run's topics, when it has any: ``names()`` gives every topic of the broker, or ``None`` when it cannot be listed, and ``delete(name)`` says whether
    the deletion of one topic succeeded. ``catalog_data`` is the registered volume that holds the files that the catalog's tags name; it is removed only
    when they are released (``data_released``). ``cluster`` runs one ``kubectl`` command for the run's cluster objects, when it has any, with the text of its
    standard input as a second argument when the command reads one, and gives its exit code and standard output. ``host_folders`` reaches the run's folders
    on a host: ``held(path)`` says whether a real folder of exactly that path is there, ``False`` when nothing is and ``None`` when the host did not answer so
    or something else is there, and ``delete(path, identity)`` whether the removal of that one tree succeeded: in one step on the host, and only while the
    folder at ``path`` has the identity of the run's own create (``Registry.identity_of``), so that no other directory is removed whatever took the place
    between the read and that step. A registered folder is removed only by the run that placed it: any other stays, and ``Registry.surviving_folders`` names
    it for the owner."""

    def __init__(
        self,
        registry: Registry,
        docker: Docker,
        *,
        nessie: Any = None,
        own_catalog: Entry | None = None,
        objects: Any = None,
        topics: Any = None,
        catalog_data: Entry | None = None,
        cluster: Kubectl | None = None,
        host_folders: Any = None,
    ) -> None:
        # Each read of a name gives standard error apart when ``docker`` does (``replies_apart``): lead rule E6 decides on it. The cleaner reaches Docker only
        # through the counted forms below (failure mode 25), and every command, a read too, goes only to the daemon that the registry records (failure mode
        # 28): the Docker step gate reads the record back before each command it starts (``docker_gate.GateDocker``); any other adapter is checked here.
        gated = isinstance(docker, Gated)
        self.read = self.counted(replies_apart(docker) if gated else on_recorded_daemon(registry, replies_apart(docker)))
        if own_catalog is not None:
            registry.references_go_with(own_catalog)
        if catalog_data is not None:
            registry.require(catalog_data)
        self.catalog_data = catalog_data
        self.registry = registry
        self.docker: Any = self.counted(docker if gated else on_recorded_daemon(registry, docker))
        # A stop or removal of an entry goes through the gate's ``destroy`` (rule G2), which checks the record lines that it depends on; ``act_words`` alone
        # writes its words.
        self.destroyer: Any = self.counted(docker.destroy if isinstance(docker, Gated) else self.stand_in_destroy)
        self.nessie = nessie
        self.own_catalog = own_catalog
        self.objects = objects
        self.topics = topics
        self.cluster = cluster
        self.host_folders = host_folders

    @property
    def left(self) -> set[Entry]:
        """The Docker entries that no attempt of the cleanup proved absent: possibly left behind (failure mode 19). The set is the run's, so the gate's report
        (``docker_gate.report``) names each of them in the saved record and log (rule G4)."""
        return self.registry.state.left

    @property
    def gone(self) -> set[Entry]:
        """The containers that a whole, clean read of the exact name proved absent (rule M4.1(d))."""
        return self.registry.state.gone

    def stand_in_destroy(self, entry: Entry, verb: str, identity: str | None = None) -> tuple[int, str]:
        """The stop or removal of ``entry`` by a stand-in engine of a test, which has no gate."""
        code, out = self.docker(act_words(verb, entry, identity=identity))
        return code, out

    def counted[Result](self, call: Callable[..., Result]) -> Callable[..., Result]:
        """``call``, one command of Docker that the cleanup sends, as a counted launch of the run's ledger (failure mode 25): a survivor of its process leaves
        the launch without an outcome line, and the cleanup inconclusive. The command is part of the counted launch that this thread holds, if it holds one."""

        def counted_call(*arguments: Any, **keywords: Any) -> Result:
            from tests.fast import admitted_launch  # noqa: PLC0415 - circular: the launch path imports this module

            return admitted_launch.reading(self.registry, lambda: call(*arguments, **keywords))

        return counted_call

    def containers_gone(self) -> bool:
        """Rule M4.1(d): whether every registered container of the run is proved absent by a whole, clean read of its exact name (``absent``) and none has an
        open launch. A refused name was never launched. Only the absence of a retired name (``Registry.retire``: no launch takes it again) is kept between
        reads; any other name is read again each time, because a later launch of the run can still make it. While a launch is not settled (failure mode
        23) no container is proved gone: a cut command, a one-off's above all, can still make one that no registered name holds."""
        if self.registry.unsettled_launches():
            return False
        for entry in self.registry.entries("container"):
            if self.registry.refused(entry) or entry in self.gone:
                continue
            if self.registry.open_launch(entry) or not self.absent(entry):
                return False
            if self.registry.retired(entry):
                self.gone.add(entry)
        return True

    def absent(self, entry: Entry) -> bool:
        """Whether a read by the one shared rule (``name_free``) shows the entry's exact name absent. A read that cannot run, or any reply but a whole, clean
        one that shows nothing of the name, is no proof."""
        try:
            return name_free(self.read, entry.kind, entry.name) is True
        except (*NO_ANSWER, RegistryWriteError):
            return False

    def present(self, entry: Entry) -> bool:
        """Whether the inspect of the entry's exact name exits 0 with a whole, clean reply, the exact-name listing exits 0 with a clean reply of exactly that
        name and, for a container, a listing of running containers by that exact name exits 0 with an empty, clean reply: a kept resource that is there and
        does not run."""
        try:
            code, out, err = self.read(inspect_words(entry.kind, entry.name))
            # Failure mode 22: only a whole label reply shows the kept resource.
            if code != 0 or err or whole_labels(out) is NOT_WHOLE:
                return False
            # The review of design M4 (Medium 5): only a whole, clean exact-name listing that names exactly this name shows the kept resource there.
            if self.read(listing_words(entry.kind, entry.name)) != (0, f"{entry.name}\n", ""):
                return False
            if entry.kind != "container":
                return True
            words, form = LISTINGS["container"]
            code, out, err = self.read([*words, "--filter", f"name=^/{entry.name}$", "--filter", "status=running", "--format", form])
        except (*NO_ANSWER, RegistryWriteError):
            return False
        return (code, out, err) == (0, "", "")

    def shown(self, entry: Entry) -> bool:
        """Whether a whole, clean read shows the Docker name of ``entry`` there (``present_labels``). Anything else, absence included, shows nothing."""
        try:
            return present_labels(self.read, entry.kind, entry.name) is not None
        except (*NO_ANSWER, RegistryWriteError):
            return False

    def remove_named(self, entry: Entry) -> bool:
        """Remove the Docker resource of a name that the run marked free before its launch, by its exact name, and say whether a later read proved it absent
        (failure modes 18 and 19). Each attempt sends the removal and reads; an attempt whose removal or read raises, or whose read is unclear, is one failed
        attempt and the next one follows, unless a process of the run may still run (failure mode 25): no retry starts beside a reader or a removal that
        outlived its kill, the name is kept and the cleanup is inconclusive. A name that no attempt proved absent stays in ``left``."""
        from tests.fast import admitted_launch  # noqa: PLC0415 - circular: the launch path imports this module

        return admitted_launch.reading(self.registry, lambda: self.removal_attempts(entry, admitted_launch.may_run), (entry,))

    def removal_attempts(self, entry: Entry, may_still_run: Callable[[Registry], bool]) -> bool:
        """The removal of the entry's name, retried while it is there. None starts after the time of the cleanup's part ended
        (``admitted_launch.asked_until``), also when the question whether a process may still run used the last of it."""
        from tests.fast import admitted_launch  # noqa: PLC0415 - circular: the launch path imports this module

        for attempt in range(REMOVAL_ATTEMPTS):
            if (attempt and may_still_run(self.registry)) or admitted_launch.out_of_time():
                break
            with contextlib.suppress(*NO_ANSWER):
                self.destroyer(entry, "remove")
            if self.absent(entry):
                self.left.discard(entry)
                if entry.kind == "container":
                    self.gone.add(entry)
                return True
        self.left.add(entry)
        return False

    def remove_unsettled(self, entry: Entry) -> bool:
        """Remove the Docker resource of a name that the run marked free and whose launch is not settled (a lost one: its command was cut after its process
        started), and settle it when the removal proves it (failure mode 24). Everything that settles it is read inside one launch of the run's ledger
        (``admitted_launch.counted``): the read that shows the name there, the removal and the read that proves it absent. A process of those reads that may
        still run (``admitted_launch.unconfirmed``) ends the sweep before the removal, and leaves the launch with no outcome line, so this sweep and every later
        one keep the name (``Registry.awaiting``) and the cleanup stays inconclusive. The name is proved gone for the lost launches only when the sweep's own
        launch has its outcome line, so no later read settles what an earlier one left running. A sealed registry launches nothing: it removes nothing that is
        not settled."""
        from tests.fast import admitted_launch  # noqa: PLC0415 - circular: the launch path imports this module

        seen = False

        def settle() -> bool:
            nonlocal seen
            seen = self.shown(entry)
            return not admitted_launch.unconfirmed() and self.remove_named(entry)

        try:
            removed = admitted_launch.counted(self.registry, [entry], settle)
        except RegistryWriteError:
            self.left.add(entry)
            return False
        if self.registry.awaiting(entry):
            self.left.add(entry)
            return False
        if seen and removed:
            self.registry.seen_gone(entry)
        return removed

    def labelled(self, entry: Entry) -> bool | None:
        """Whether the Docker resource of the entry's exact name is the run's (lead rule E6): ``True`` only for the proof of ``owner_shown``, whose one whole
        reply names that exact resource and carries the entry's label; ``None`` when the inspect shows no resource of that name and an exact-name listing that
        exits 0 with no error text does not list it; ``False`` for anything else (another resource or label, an error text, a cut reply, a failed listing),
        which proves nothing and shows nothing gone."""
        code, out, err = self.read(owner_words(entry.kind, entry.name))
        if code == 0 or out.strip():
            return owner_shown(entry, code, out, err)
        code, out, err = self.read(listing_words(entry.kind, entry.name))
        names = listed_names(entry.kind, code, out)
        return None if names is not None and not err and entry.name not in names else False

    def prove(self, entry: Entry) -> bool:
        """Whether the run owns the Docker resource of the entry, proving it now when it was not proved: a command that the run sent could have created it
        (``Registry.sending``), and the engine holds the exact name with the entry's label. The name and the label hold the run's token, which no name of the
        engine held before the run's setup (``names_unused``), and a one-off launches only under a name that a read showed free
        (``admitted_launch.launched_one_off``). The proof is written before it counts. With no such command or no answer the entry stays as it was; a create
        that ended with its own answer (``Registry.end_creation``) keeps its marks. A proof that cannot be written raises ``RegistryWriteError`` and leaves the
        entry pending. The shared teardown step (``run_minimal.remove_registered``) calls this for each pending entry before it removes what the run owns, and
        the read-back for each container that it launched itself (``settle_launched``), in the process that marked the launch: a registry that is loaded again
        holds no mark."""
        if self.registry.owns(entry):
            return True
        if entry.kind not in REMOVED_DOCKER_KINDS:
            raise ValueError("only a Docker resource that the run removes is proved by its labels")
        if not self.registry.sent(entry):
            return False
        self.registry.require_writable()
        try:
            held = self.labelled(entry) is True
        except NO_ANSWER:
            return False
        if held:
            self.registry._record_created(entry)
        return held

    def prove_pending(self) -> None:
        """Prove each pending Docker resource that is there and that a sent command could have created. A runner calls it right after its commands that create
        more than they report one by one (``up`` and a one-off of a Compose service, which make a network and volumes); the shared teardown step proves
        the same entries again, so a reply that was lost after the create still leaves its resource the run's to remove."""
        for entry in self.registry.unresolved():
            if entry.kind in REMOVED_DOCKER_KINDS:
                self.prove(entry)

    def settle_launched(self, keep: Collection[Entry] = ()) -> None:
        """The first part of a teardown's removal of containers: prove, by the engine's labels of its exact name (``prove``), each container whose launch the
        run marked and whose creation no answer proved. An interrupt, an exit of the client's own (125), a read that failed after no answer or a container
        that the engine made late leaves it so; the removal that follows then removes the survivor that carries the run's name and label."""
        for entry in self.registry.entries("container"):
            if entry not in keep and not self.registry.owns(entry) and self.registry.sent(entry):
                self.prove(entry)

    def confirm_gone(self, keep: Collection[Entry] = ()) -> bool:
        """Whether a read proves absent (``absent``) each container but the kept ones that the run made, marked or launched, and no launch of the run is
        unsettled. A read that fails, or a container that is still there, confirms nothing: the entry is noted (``Registry.unsettle``), so the run keeps the
        folders that it may mount and its read-back fails and names it."""
        gone = not self.registry.unsettled_launches()
        for entry in self.registry.entries("container"):
            if entry in keep or self.registry.refused(entry) or not (self.registry.owns(entry) or self.registry.sent(entry)):
                continue
            if self.registry.open_launch(entry) or not self.absent(entry):
                self.registry.unsettle(entry)
                gone = False
        return gone

    def reference_gone(self, name: str) -> bool:
        """Whether a read of the catalog answers that it holds no reference of ``name``. A reference that is there, any other refusal and no catalog to read
        are no proof."""
        if self.nessie is None:
            return False
        try:
            self.nessie.reference(name)
        except NessieError as error:
            return error.status == NOT_FOUND_STATUS and error.error_code == REFERENCE_MISSING
        return False

    def data_released(self) -> bool:
        """Whether no tag can name the files of ``catalog_data`` any more: a read says that each registered tag is gone, or the engine shows that the volume
        of the run's own catalog, which holds them, is absent."""
        if all(self.reference_gone(tag.name) for tag in self.registry.entries("tag")):
            return True
        if self.own_catalog is not None and self.registry.cleared(self.own_catalog):
            return self.absent(self.own_catalog)
        return self.own_catalog is not None and self.labelled(self.own_catalog) is None

    def remove(self, entry: Entry) -> bool:
        """Ask for the removal of the entry's resource, after the checks of its kind, and say whether the request succeeded or there was nothing to remove. A
        resource whose creation is not proved is never asked to go. The answer is no proof: only ``read_back`` is."""
        if entry.kind in KEPT_DOCKER_KINDS:
            raise ValueError("the run removes no image tag: the operator's prune command does (tests.fast.image_tag)")
        if not self.registry.owns(entry) or entry.kind == DAGSTER_LAUNCH:
            return False
        if self.registry.open_launch(entry) or self.registry.awaiting(entry):
            # Rule M4.1(b) and failure mode 23: a launch that has not returned, or has no outcome line, can still make the name after any removal, so nothing
            # of it is removed; it is possibly left.
            self.left.add(entry)
            return False
        try:
            if entry.kind in OWN_DATA_KINDS and not self.containers_gone():
                # Rules M4.1(d) and M4.2: a container of the run that may still be there can still read or write the run's own data, so the data stays.
                # Nothing was asked of it, so a volume keeps its name for the run's later launches, and it is possibly left.
                if entry.kind in REMOVED_DOCKER_KINDS:
                    self.left.add(entry)
                return False
            if entry.kind in REMOVED_DOCKER_KINDS:
                # Failure mode 31: the removal is asked only from a record that reads back and holds the name's retirement. Else nothing is asked, also at a
                # retry.
                self.registry.require_record()
                self.registry.retire(entry)
        except (*NO_ANSWER, RegistryWriteError):
            if entry.kind in REMOVED_DOCKER_KINDS:
                self.left.add(entry)
            return False
        try:
            if entry.kind == OBJECT:
                return self.delete_object(entry)
            if entry.kind == TOPIC:
                return self.delete_topic(entry)
            if entry.kind in CLUSTER_KINDS:
                return self.delete_cluster_object(entry)
            if entry.kind == HOST_FOLDER:
                return self.delete_host_folder(entry)
            if entry.kind in REMOVED_DOCKER_KINDS and self.registry.cleared(entry):
                if entry is self.catalog_data and not self.data_released():
                    self.left.add(entry)
                    return False
                if self.registry.unsettled(entry):
                    return self.remove_unsettled(entry)
                return self.remove_named(entry)
            if entry.kind in REMOVED_DOCKER_KINDS:
                found = self.labelled(entry)
                if found is None:
                    return True
                if entry is self.catalog_data and not self.data_released():
                    return False
                return found and self.destroyer(entry, "remove")[0] == 0
            if entry.kind == "folder":
                return self.remove_folder(entry)
            return self.delete_reference(entry)
        except NO_ANSWER:
            return False
        except RegistryWriteError:
            # Round 6, rule 2: a launch line that cannot be written starts no removal and no retry. The name stays and the cleanup is inconclusive.
            self.left.add(entry)
            return False

    def stop(self, entry: Entry) -> bool:
        """Stop the entry's container, which the run owns, after the label check of its exact name. An unreadable record stops nothing."""
        self.registry.require(entry)
        if entry.kind != "container":
            raise ValueError("only a container is stopped")
        if self.registry.cleared(entry):
            try:
                return self.destroyer(entry, "stop")[0] == 0 or self.absent(entry)
            except (*NO_ANSWER, RegistryWriteError):
                return False
        if not self.registry.owns(entry):
            return False
        try:
            found = self.labelled(entry)
            if found is None:
                return True
            return found and self.destroyer(entry, "stop")[0] == 0
        except (*NO_ANSWER, RegistryWriteError):
            return False

    def cluster_items(self, kind: str, namespace: str | None, query: dict[str, str]) -> list[dict[str, Any]] | None:
        """The metadata of each object of ``kind`` that a raw read of its collection lists, in ``namespace`` or, with None, in all of them, with the field or
        label selector of ``query``, or ``None`` when it is no answer: no cluster to ask, another exit than 0, a reply that is not the whole list of that kind
        as the API writes it, by the one shared reader (``scripts.stack.groups_k3s.list_problem``: its kind and exact API version and those of each row, the
        header of a whole list with its version, no continuation, each object of the namespace asked for, no name and no UID twice, and each object of the
        selector of ``query``: each label of the label selector with its value, and the name of the field selector), or an object without its metadata. A shard
        or a first page can leave out a registered object, and a list with one object of another selector is not the list that was asked for, so neither ever
        counts as the object's absence or as its presence."""
        if self.cluster is None:
            return None
        group, plural = CLUSTER_COLLECTIONS[kind]
        base = f"{group}/namespaces/{namespace}/{plural}" if namespace and kind != NAMESPACE_KIND else f"{group}/{plural}"
        code, out = self.cluster(["get", "--raw", f"{base}?{urlencode(query)}"])
        document = strict_document(out) if code == 0 else None
        name = query.get("fieldSelector", "").removeprefix("metadata.name=") or None
        labels = dict(pair.partition("=")[::2] for pair in query.get("labelSelector", "").split(",") if pair)
        if (
            not isinstance(document, dict)
            or list_problem(document, cluster_asked(kind, namespace if kind != NAMESPACE_KIND else None, name), labels) is not None
        ):
            return None
        found = [cluster_metadata(item) for item in document["items"]]
        items = [item for item in found if item is not None]
        return items if len(items) == len(found) else None

    def cluster_scope(self, namespace: str) -> list[str]:
        return ["--namespace", namespace] if namespace else []

    def held_object(self, entry: Entry) -> bool | None:
        """Whether the object of the entry's exact name is the run's: its proved UID and its run label. ``None`` when a read of exactly that name, which
        answers, shows no object; ``False`` for another object of that name or no answer."""
        parts = cluster_parts(entry.kind, entry.name)
        if parts is None:
            return False
        namespace, short = parts
        items = self.cluster_items(entry.kind, namespace, {"fieldSelector": f"metadata.name={short}"})
        if items is None:
            return False
        if not items:
            return None
        key, value = labels_of(entry)
        held = items[0]
        same = len(items) == 1 and (held["namespace"], held["name"]) == (namespace, short) and held["uid"] == self.registry.uid_of(entry)
        return same and held["labels"].get(key) == value

    def delete_cluster_object(self, entry: Entry) -> bool:
        """Delete the run's object with the precondition that it has the proved UID, then wait until it is gone. A read alone could not keep another object
        that takes the name after it. The deletion counts only when its answer is that object of that UID or the API's Status of success about it
        (``bound_deletion`` of the shared reader): an acknowledgement of anything else is no deletion of the run's object, whatever a later read shows."""
        found = self.held_object(entry)
        if found is None:
            return True
        parts = cluster_parts(entry.kind, entry.name)
        if not found or parts is None or self.cluster is None:
            return False
        namespace, short = parts
        precondition = {"uid": self.registry.uid_of(entry)}
        options = {"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Background", "preconditions": precondition}
        path = CLUSTER_PATHS[entry.kind].format(namespace=namespace, name=short)
        code, out = self.cluster(["delete", "--raw", path, "-f", "-"], json.dumps(options))
        uid = self.registry.uid_of(entry)
        if code != 0 or uid is None or not bound_deletion(None, strict_document(out), cluster_asked(entry.kind, namespace, short), uid):
            return False
        waited = ["wait", "--for=delete", f"{entry.kind}/{short}", *self.cluster_scope(namespace), f"--timeout={CLUSTER_DELETE_SECONDS}s"]
        return self.cluster(waited)[0] == 0

    def delete_host_folder(self, entry: Entry) -> bool:
        """Remove the run's folder on a host after the adapter says that a real folder of exactly that path is there. The host's answers are the observation
        of the folder (``Registry.observe``): gone when it says that nothing is there or that the removal succeeded, and still there when it says that
        anything else is or gives no answer. Nothing asks the local disk. A registry that was loaded from an earlier run's file is never acted on: the folder
        stays, and ``Registry.surviving_folders`` names it."""
        if self.registry.loaded:
            self.registry.observe(entry, left=True)
            return False
        held = None if self.host_folders is None else self.host_folders.held(entry.name)
        identity = self.registry.identity_of(entry)
        if held is None or identity is None:
            self.registry.observe(entry, left=held is not False)
            return False
        gone = held is False or self.host_folders.delete(entry.name, identity) is True
        self.registry.observe(entry, left=not gone)
        return gone

    def delete_object(self, entry: Entry) -> bool:
        held = None if self.objects is None else self.objects.held(entry.name)
        if held is None:
            return False
        return held is False or self.objects.delete(entry.name) is True

    def delete_topic(self, entry: Entry) -> bool:
        found = None if self.topics is None else self.topics.names()
        if found is None:
            return False
        return entry.name not in found or self.topics.delete(entry.name) is True

    def delete_reference(self, entry: Entry) -> bool:
        confirmed = self.registry.hash_of(entry)
        if self.nessie is None:
            return False
        try:
            live = self.nessie.reference(entry.name)
        except NessieError as error:
            return error.status == NOT_FOUND_STATUS and error.error_code == REFERENCE_MISSING
        if confirmed is None or live.kind != REFERENCE_KINDS[entry.kind] or live.hash != confirmed:
            return False
        self.nessie.delete_reference(entry.name, confirmed, live.kind)
        return True

    def listed(self, kind: str, label: str, *extra: str) -> list[str] | None:
        words, form = LISTINGS[kind]
        code, out = self.docker([*words, "--filter", f"label={label}", *extra, "--format", form])
        return listed_names(kind, code, out)

    def references(self) -> list[str]:
        """The name of every branch and tag of the catalog (``reference_items``)."""
        return list(self.reference_items())

    def reference_items(self) -> dict[str, tuple[str, str]]:
        """Every branch and tag of the catalog as {name: (type, hash)}, read with ``scripts.stack.tags.reference_items``: a page that does not say exactly
        whether more pages follow, a missing or repeated page token, an item with no type, name and hash of the form and a name that is listed twice are
        errors, so no listing ends too early and none is read in part."""
        return reference_items(self.nessie)

    def read_back(self, keep: Collection[Entry] = ()) -> bool:
        """The cleanup answer of the run: true only when no entry is unresolved, every launch of the launch ledger is settled (failure mode 23), nothing with
        a run label or under a registered name of a kind that the run removes remains but the entries of ``keep``, each of which is there and none of which
        runs, no registered folder or object remains but a kept one, and no topic or reference whose name holds the run's token remains but a kept one. An
        image tag is of no kind that the run removes, so the read-back reads none. A listing that fails is no answer. A run that registered nothing made
        nothing. No container of a minimal run starts during the read-back: the registry is sealed for it (``seal``), and a runner whose read of an object
        launches a one-off reads in its teardown and gives the read-back those answers. The objects are read first: with a registry that is not sealed, a read
        of one can launch a container, which is settled before the verdict (``settle_read_back``) and which the Docker listings and the count of the unresolved
        entries see after it. The settlement runs once more after every read, also when a read raised, so a container that the engine made after the first
        settlement, or that a read which raised left, is settled before the verdict too; the verdict counts what that settlement leaves unsettled."""
        for entry in keep:
            self.registry.require(entry)
        launched = len(self.registry.entries("container"))
        clean = False
        try:
            # The first read settles what it launched before any other read; the settlement after the last one is in ``finally``.
            objects = self.objects_clear(keep)
            self.settle_read_back(launched, keep)
            checks = (
                self.docker_clear,
                self.folders_answer,
                self.topics_clear,
                self.references_clear,
                self.cluster_clear,
                self.host_folders_clear,
            )
            listed = all([objects, *[clear(keep) for clear in checks]])
            clean = listed and not self.registry.unresolved() and not self.registry.unsettled_launches() and not self.survivors()
        except (*NO_ANSWER, RegistryWriteError):
            clean = False
        finally:
            self.settle_read_back_closed(launched, keep)
        return clean and not self.registry.not_gone()

    def settle_read_back_closed(self, start: int, keep: Collection[Entry]) -> None:
        """The last settlement of the read-back (``settle_read_back``): a settlement that raises leaves each container that the read-back launched
        unsettled (``Registry.unsettle``), so the verdict fails."""
        try:
            self.settle_read_back(start, keep)
        except (*NO_ANSWER, RegistryWriteError):
            for entry in self.registry.entries("container")[start:]:
                if entry not in keep:
                    self.registry.unsettle(entry)

    def settle_read_back(self, start: int, keep: Collection[Entry]) -> None:
        """Settle each container that the read-back itself launched (each registered after the first ``start``) as a teardown settles its own: a survivor of
        a marked launch with the run's name and label is proved (``settle_launched``) and removed, and each one is confirmed gone, else it is noted as
        unsettled (``Registry.unsettle``) and the verdict fails. A container that is not there is removed by nothing."""
        launched = [entry for entry in self.registry.entries("container")[start:] if entry not in keep]
        if not launched:
            return
        self.settle_launched(keep)
        for entry in launched:
            if self.registry.owns(entry):
                self.remove(entry)
            if (self.registry.owns(entry) or self.registry.sent(entry)) and self.labelled(entry) is not None:
                # A container that the engine made late, after the proof above: proved by its exact name and label, removed and read once more. Only one
                # that is still there is unsettled.
                if self.prove(entry):
                    self.remove(entry)
                if self.labelled(entry) is not None:
                    self.registry.unsettle(entry)

    def survivors(self) -> bool:
        """Whether a process of the run, held by the ledger or by the run's in-memory record (a read of the sealed read-back that has no line), may still run
        (``admitted_launch.may_run``): the read-back is not clean while one does, whatever its replies said (round 6, rule 3)."""
        from tests.fast import admitted_launch  # noqa: PLC0415 - circular: the launch path imports this module

        return admitted_launch.may_run(self.registry)

    def docker_clear(self, keep: Collection[Entry]) -> bool:
        """Whether each Docker name that the run marked free before its launch is proved absent, or kept and there and not running, by one read of that
        name (failure mode 20). The entries of a runner that does not launch by that path yet read back by its run labels, as before."""
        entries = [entry for entry in self.registry.entries(*REMOVED_DOCKER_KINDS) if not self.registry.refused(entry)]
        named = all([self.present(entry) if entry in keep else self.absent(entry) for entry in entries if self.registry.cleared(entry)])
        volumes = self.volumes_clear(keep)
        if all(self.registry.cleared(entry) for entry in entries):
            return named and volumes
        return named and volumes and self.labels_clear(keep)

    def labels_clear(self, keep: Collection[Entry]) -> bool:
        entries = self.registry.entries(*REMOVED_DOCKER_KINDS)
        clear = True
        for label in dict.fromkeys(entry.label for entry in entries):
            for kind in REMOVED_DOCKER_KINDS:
                found = self.listed(kind, label)
                kept = {entry.name for entry in keep if entry.kind == kind and entry.label == label}
                clear = clear and found is not None and set(found) <= kept and kept <= set(found)
            running = {entry.name for entry in keep if entry.kind == "container" and entry.label == label}
            if running:
                found = self.listed("container", label, "--filter", "status=running")
                clear = clear and found is not None and not running & set(found)
        return all((clear, self.names_clear(keep)))

    def volumes_clear(self, keep: Collection[Entry]) -> bool:
        """Whether every volume that is there now, but a kept one, was there before the run's first one-off (``Registry.volumes_before``): a volume that a
        one-off left with no label holds no name or label of the run, so only this comparison of names sees it. Nothing is removed by it.
        ``Registry.new_volumes`` says whether such a volume was found. A run that launched no one-off through the shared launch or the gate has no list to
        compare."""
        before = self.registry.volumes_before
        if before is None:
            return True
        after = volume_names(self.docker)
        if after is None:
            return False
        self.registry.new_volumes = bool(after - before - {entry.name for entry in keep if entry.kind == "volume"})
        return not self.registry.new_volumes

    def names_clear(self, keep: Collection[Entry]) -> bool:
        """Whether no registered Docker name but a kept one is there, whatever its labels."""
        clear = True
        for kind in REMOVED_DOCKER_KINDS:
            launched = [entry for entry in self.registry.entries(kind) if entry not in keep and not self.registry.refused(entry)]
            wanted = {entry.name for entry in launched} - {entry.name for entry in keep if entry.kind == kind}
            if wanted:
                words, form = LISTINGS[kind]
                code, out = self.docker([*words, "--format", form])
                names = listed_names(kind, code, out)
                clear = clear and names is not None and not wanted & set(names)
        return clear

    def cluster_clear(self, keep: Collection[Entry]) -> bool:
        """Whether, with any registered cluster object, every cluster kind lists nothing with the run label in any namespace but the kept objects, each there
        with its proved UID, and no registered name but a kept one is there."""
        entries = self.registry.entries(*CLUSTER_KINDS)
        if not entries:
            return True
        clear = True
        label = f"{RUN_LABEL}={self.registry.run}"
        for kind in CLUSTER_KINDS:
            items = self.cluster_items(kind, None, {"labelSelector": label})
            kept = {(*(cluster_parts(kind, entry.name) or ("", "")), self.registry.uid_of(entry)) for entry in keep if entry.kind == kind}
            clear = clear and items is not None and {(item["namespace"], item["name"], item["uid"]) for item in items} == kept
        return all((clear, *[self.held_object(entry) is None for entry in entries if entry not in keep and not self.registry.refused(entry)]))

    def objects_clear(self, keep: Collection[Entry]) -> bool:
        wanted = [entry for entry in self.registry.entries(OBJECT) if entry not in keep]
        return all([self.objects is not None and self.objects.held(entry.name) is False for entry in wanted])

    def folders_clear(self, keep: Collection[Entry]) -> bool:
        """Whether every registered folder of this computer but a kept one (and a staging folder that stays with a kept one) is gone, with every name that its
        removal uses (``folder_gone``); each reading is the folder's observation. A runner whose folder is on a host replaces this with the host's own check."""
        folders = self.registry.entries("folder")
        clear = True
        for entry in folders:
            if entry in keep or self.serves_kept(entry, folders, keep):
                continue
            gone = self.folder_gone(entry)
            self.registry.observe(entry, left=not gone)
            clear = clear and gone
        return clear

    def serves_kept(self, entry: Entry, folders: list[Entry], keep: Collection[Entry]) -> bool:
        """Whether ``entry`` is the staging folder of a directory in which a kept folder stays: it stays with that folder."""
        return self.is_staging(entry) and any(other in keep and Path(other.name).parent == Path(entry.name).parent for other in folders)

    def folder_gone(self, entry: Entry) -> bool:
        """Whether neither the folder's name nor any name that its removal uses (the staged one and the two older ones) has anything at it."""
        path = Path(entry.name)
        return all(proven_absent(name) for name in (path, staged_name(path, entry, self.registry.run), *older_names(path, entry.number)))

    def is_staging(self, entry: Entry) -> bool:
        return Path(entry.name).name == f"{STAGING}{self.registry.run}"

    def staging_of(self, directory: Path) -> Entry | None:
        """The registered staging folder of ``directory`` when it is the run's own: proved with an identity that the folder there still has."""
        name = str(directory / f"{STAGING}{self.registry.run}")
        for entry in self.registry.entries("folder"):
            if entry.name == name:
                identity = self.registry.identity_of(entry)
                return entry if self.registry.owns(entry) and identity is not None and folder_identity(Path(name)) == identity else None
        return None

    def make_staging(self, directory: Path) -> Entry | None:
        """The staging folder of ``directory``: the one that the run made, or a new one, registered before it is made, made exclusively with mode 0700 and
        proved with its identity. A name that is taken, a folder that cannot be made and a registry that cannot be written give none."""
        found = self.staging_of(directory)
        if found is not None:
            return found
        name = directory / f"{STAGING}{self.registry.run}"
        if any(entry.name == str(name) for entry in self.registry.entries("folder")) or not proven_absent(name):
            return None
        placement = self.registry.placement
        if placement is None:
            return None
        entry = self.registry.add("folder", str(name))
        try:
            placement.write_path(name).mkdir(mode=0o700)
            data_cache.journal_folder(name, placement)
        except OSError, data_cache.DataCacheError:
            return None
        identity = folder_identity(name)
        if identity is None:
            return None
        self.registry._record_created(entry, identity=identity)
        data_cache.admit(name, placement)
        return entry

    def remove_folder(self, entry: Entry) -> bool:
        """Remove the registered folder only when the placement of this registry's own run placed and admitted exactly that folder, through that placement
        (never a second check of the places), in the way of mode 16 of the module's failure modes, and say whether it is gone; the staging folder is removed
        after the last folder that it serves. A folder that an earlier or interrupted run recorded, or that this placement did not admit, is removed by no one
        but the owner: nothing is moved or removed, and ``Registry.surviving_folders`` names it while it is there."""
        path = Path(entry.name)
        placement = self.registry.placement
        identity = self.registry.identity_of(entry)
        if placement is None or path not in placement.added or identity is None:
            gone = self.folder_gone(entry)
            self.registry.observe(entry, left=not gone)
            # A folder that another run recorded and that is gone leaves nothing to remove.
            return gone and (placement is None or path not in placement.added)
        if self.is_staging(entry):
            removed = self.release_staging(entry, placement)
        else:
            removed = self.remove_registered_folder(entry, path, identity, placement)
            staging = self.staging_of(path.parent)
            removed = removed and (staging is None or self.release_staging(staging, placement))
        self.registry.observe(entry, left=not self.folder_gone(entry))
        return removed

    def remove_registered_folder(self, entry: Entry, path: Path, identity: str, placement: data_cache.Placement) -> bool:
        staged = staged_name(path, entry, self.registry.run)
        sources = [name for name in (path, *older_names(path, entry.number)) if not proven_absent(name)]
        if not proven_absent(staged):
            return folder_identity(staged) == identity and not sources and remove_staged(staged, placement)
        if not sources:
            return True
        if len(sources) > 1 or folder_identity(sources[0]) != identity:
            return False
        staging = self.make_staging(path.parent)
        if staging is None:
            return False
        try:
            rename_noreplace(placement.removal_path(sources[0]), placement.write_path(staged))
        except OSError, data_cache.DataCacheError:
            return False
        if folder_identity(staged) != identity:
            with contextlib.suppress(OSError, data_cache.DataCacheError):
                rename_noreplace(placement.removal_path(staged), placement.write_path(sources[0]))
            return False
        return remove_staged(staged, placement)

    def release_staging(self, entry: Entry, placement: data_cache.Placement) -> bool:
        """Remove the staging folder when it is empty and no other registered folder of its directory is still there; else leave it for the last of them."""
        path = Path(entry.name)
        identity = self.registry.identity_of(entry)
        if identity is None:
            return False
        if proven_absent(path):
            return True
        others = [other for other in self.registry.entries("folder") if other is not entry and Path(other.name).parent == path.parent]
        if not all(self.folder_gone(other) for other in others):
            return True
        if folder_identity(path) != identity:
            return False
        try:
            placement.removal_path(path).rmdir()
        except OSError, data_cache.DataCacheError:
            return False
        return proven_absent(path)

    def folders_answer(self, keep: Collection[Entry]) -> bool:
        """``folders_clear`` and the observation that it stands for: an answer that observed no folder one by one (a host's own check of its one folder) is
        the observation of every registered folder that is not kept."""
        before = self.registry.noted
        clear = self.folders_clear(keep)
        if self.registry.noted == before:
            for entry in self.registry.entries("folder"):
                if entry not in keep:
                    self.registry.observe(entry, left=not clear)
        return clear

    def host_folders_clear(self, keep: Collection[Entry]) -> bool:
        """Whether the adapter says of each registered folder on a host that it is there when it is kept, and that nothing is at its path when it is not."""
        clear = True
        for entry in self.registry.entries(HOST_FOLDER):
            held = None if self.host_folders is None else self.host_folders.held(entry.name)
            if entry not in keep:
                self.registry.observe(entry, left=held is not False)
            clear = clear and held is (entry in keep)
        return clear

    def topics_clear(self, keep: Collection[Entry]) -> bool:
        if not self.registry.entries(TOPIC):
            return True
        found = None if self.topics is None else self.topics.names()
        kept = {entry.name for entry in keep if entry.kind == TOPIC}
        return found is not None and {name for name in found if self.registry.run in name} <= kept and kept <= set(found)

    def references_clear(self, keep: Collection[Entry]) -> bool:
        if not self.registry.entries(*REFERENCE_KINDS):
            return True
        if self.own_catalog is not None:
            # The volume is read back with every other volume of its label. A kept catalog keeps its references, each named as kept: they cannot be listed,
            # because the catalog of a stopped project does not answer.
            return self.own_catalog not in keep or all(entry in keep for entry in self.registry.entries(*REFERENCE_KINDS))
        found = None if self.nessie is None else self.reference_items()
        if found is None:
            return False
        kept = {entry.name: entry for entry in keep if entry.kind in REFERENCE_KINDS}
        return {name for name in found if self.registry.run in name} <= set(kept) and all(
            self.shows_as_kept(found.get(name), entry) for name, entry in kept.items()
        )

    def shows_as_kept(self, shown: tuple[str, str] | None, entry: Entry) -> bool:
        """Whether the listing shows the kept ``entry`` as what it is: a reference of its type and, when the registry holds the hash that the run confirmed for
        it, at that hash. A kept reference whose hash was never confirmed is checked by its name and type only."""
        confirmed = self.registry.hash_of(entry)
        return shown is not None and shown[0] == REFERENCE_KINDS[entry.kind] and (confirmed is None or shown[1] == confirmed)


TRACKED_COMPOSE = (Path(__file__).resolve().parents[2] / "compose" / "compose.yml",)


def guarded_projects(project: str) -> tuple[str, str]:
    """The two Compose projects in which a start of ``project`` through the start guard (``scripts/stack/guard/compose_guard.py``) creates: its own and its
    trial project."""
    return project, f"{project}{TRIAL_SUFFIX}"


def register_resources(
    registry: Registry,
    project: str,
    definitions: Mapping[str, Any],
    services: Collection[str],
    others: Sequence[tuple[str, str]],
    *,
    guarded: bool = False,
) -> list[Entry]:
    """Record the Compose project ``project`` for a start of ``services``: in the run record the effective name of each container that the start can make and
    what each service brings up (failure mode 32), and an entry for each of those containers and for each of ``others``, the (kind, name) of its volumes and
    networks. ``guarded``: the start goes through the start guard, so the same is recorded for its trial project (``guarded_projects``). Every name is checked
    before anything is recorded, so a refused one records nothing."""
    projects = guarded_projects(project) if guarded else (project,)
    containers = {one: effective_containers(one, definitions, services) for one in projects}
    wanted: list[tuple[str, str, str]] = []
    for one in projects:
        wanted += [("container", name, one) for name in containers[one].values()]
        wanted += [(kind, f"{one}{name.removeprefix(project)}", one) for kind, name in others]
    names = {(kind, name) for kind, name, _ in wanted}
    if len(names) != len(wanted) or names & {(entry.kind, entry.name) for entry in registry.entries()}:
        raise ValueError("a name of the project is held by an entry of the registry already, or twice by the project")
    if any(registry.run not in name or NAME.fullmatch(name) is None for _, name in names):
        raise ValueError("a name of the project does not hold the run's token, so it is not the run's to launch or remove")
    for one in projects:
        registry.project(one, {service: {"container": name, "waits": waited_for(definitions[service] or {})} for service, name in containers[one].items()})
    return [registry.add(kind, name, f"{COMPOSE_LABEL}={one}") for kind, name, one in wanted]


def register_compose(
    registry: Registry,
    project: str,
    services: Collection[str],
    volumes: Collection[str],
    *,
    files: Sequence[Path] = TRACKED_COMPOSE,
    guarded: bool = False,
) -> list[Entry]:
    """Record, before the first command of the Compose project ``project``, the container of each service that ``up`` of ``services`` starts, under its
    effective name as the Compose files ``files`` declare it (by default the repository's own), each of the named volumes ``volumes`` and the project's
    network, each with the project's own label. ``guarded``: the same names of its trial project too (``register_resources``)."""
    declared = compose_declarations(files)
    others = [("volume", f"{project}_{volume}") for volume in volumes]
    return register_resources(registry, project, declared["services"], services, [*others, ("network", f"{project}_default")], guarded=guarded)


def compose_declarations(paths: Sequence[Path]) -> dict[str, dict[str, Any]]:
    """The services, named volumes and networks that the Compose files of ``paths`` declare, with the files that each one includes. A service that a later file
    names again keeps what the earlier one declared for it and adds its mounts, its networks and the services that it waits for."""
    declared: dict[str, dict[str, Any]] = {"services": {}, "volumes": {}, "networks": {}}
    for path in paths:
        document = yaml.safe_load(path.read_text())
        if not isinstance(document, dict):
            raise ValueError("a Compose file is not one document of declarations")
        included = [item if isinstance(item, str) else item["path"] for item in document.get("include") or []]
        found = [compose_declarations([path.parent / name for name in included]), {kind: document.get(kind) or {} for kind in declared}]
        for part in found:
            declared["volumes"].update(part["volumes"])
            declared["networks"].update(part["networks"])
            for name, definition in part["services"].items():
                refuse_extends(definition)
                service = declared["services"].setdefault(name, {"volumes": [], "networks": {}, "depends_on": {}})
                for key in ("container_name", "scale", "deploy"):
                    # A later file's value takes the place of the earlier one's, as Compose merges them.
                    if key in (definition or {}):
                        service[key] = definition[key]
                service["volumes"] += (definition or {}).get("volumes") or []
                service["networks"].update(dict.fromkeys((definition or {}).get("networks") or []))
                service["depends_on"].update(dict.fromkeys(waited_for(definition or {})))
    return declared


def mounted_volume(mount: object) -> str | None:
    """The name of the named volume that a service's mount takes, or None for a folder or file of the computer, a setting that names one, a volume with no
    name and a mount that is no volume."""
    if isinstance(mount, Mapping):
        source = mount.get("source") if mount.get("type") == "volume" else None
        return str(source) if source else None
    source, colon, _ = str(mount).partition(":")
    return source if colon and source and not source.startswith(("/", ".", "$", "~")) else None


def own_resource(declared: Mapping[str, Any], kind: str, name: str) -> bool:
    """Whether the project makes the ``kind`` that its files declare as ``name``, under the project's own name for it. An external one is not the project's. One
    that no file declares, or that is declared under a name of its own, is refused: its name would not be the run's."""
    if name not in declared:
        raise ValueError(f"a service takes a {kind} that the project's Compose files do not declare")
    options = declared[name] or {}
    if options.get("external"):
        return False
    if "name" in options:
        raise ValueError(f"the project's Compose files give a {kind} a name of its own, which is not the run's")
    return True


def register_project(
    registry: Registry,
    directory: Path,
    project: str,
    services: Collection[str],
    *,
    files: Sequence[str] = ("compose.yml",),
    one_offs: Collection[str] = (),
    guarded: bool = False,
) -> list[Entry]:
    """Record, before the first command of the Compose project ``project``, what its commands can make, as the project's own Compose files declare it (rule
    M4.2): the container of each of ``services`` and of each service that they wait for (``waited_for``), since an ``up`` of them starts those too, and the
    named volumes and networks of all these services and of ``one_offs``, the services that it runs as one-offs (a one-off's
    container has a launch name of its own, which its launch registers).
    ``files`` are the project's files in ``directory``. ``guarded``: the same names of its trial project too (``register_resources``). Declarations that do not
    decide a name are a ``ValueError`` before anything is recorded."""
    declared = compose_declarations([directory / name for name in files])
    wanted = set(effective_containers(project, declared["services"], services))
    if not set(one_offs) <= set(declared["services"]):
        raise ValueError("a one-off service of the project is not declared in its Compose files")
    volumes: set[str] = set()
    networks: set[str] = set()
    for service in wanted | set(one_offs):
        definition = declared["services"][service]
        named = [name for mount in definition["volumes"] if (name := mounted_volume(mount)) is not None]
        volumes |= {name for name in named if own_resource(declared["volumes"], "volume", name)}
        joined = set(definition["networks"]) or {"default"}
        # The default network needs no declaration.
        networks |= {name for name in joined if (name == "default" and name not in declared["networks"]) or own_resource(declared["networks"], "network", name)}
    others = [*[("volume", f"{project}_{volume}") for volume in sorted(volumes)], *[("network", f"{project}_{network}") for network in sorted(networks)]]
    return register_resources(registry, project, declared["services"], services, others, guarded=guarded)


def scratch_folder(registry: Registry, prefix: str, *, within: Path | None = None) -> Path:
    """A new folder of the run in the temporary root (or in ``within``), recorded before it is made and the run's to remove only after ``mkdir`` made it. A
    path that exists is not taken: its entry stays pending, so the run never removes what is there. The path is built only from the run's placement
    (``data_cache.place``, kept by the registry; a registry made without a run places once here): its resolved temporary root, or ``within`` admitted by the
    same check. A place that overlaps the data cache or cannot be looked up refuses (``data_cache.DataCacheError``) before the registry line and the folder
    are written. The folder is admitted for staging with that placement."""
    if registry.placement is None:
        registry.placement = data_cache.place()
    placement = registry.placement
    root = placement.temporary if within is None else placement.admit(within)
    path = root / f"{prefix}_{registry.run}"
    entry = registry.add("folder", str(path))
    placement.write_path(path).mkdir(mode=0o700)
    data_cache.journal_folder(path, placement)
    identity = folder_identity(path)
    if identity is None:
        raise OSError("the folder that was just made is not a directory")
    registry._record_created(entry, identity=identity)
    data_cache.admit(path, placement)
    return path


def folder_identity(path: Path) -> str | None:
    """The device and the inode number of the directory at ``path`` as ``"<device>:<inode>"``, or ``None`` when a look-up of the name itself (never of what a
    link points to) does not find a directory."""
    try:
        found = path.lstat()
    except OSError:
        return None
    return f"{found.st_dev}:{found.st_ino}" if stat.S_ISDIR(found.st_mode) else None


def older_names(path: Path, number: int) -> list[Path]:
    """The two names that earlier removals moved a folder to, beside it: a folder of the registered identity at either is finished, any other is not touched."""
    return [path.with_name(path.name + REMOVING), path.with_name(f"{path.name}{REMOVING}{number}")]


def staged_name(path: Path, entry: Entry, run: str) -> Path:
    """The name that the removal of ``entry``'s folder at ``path`` moves it to, in the staging folder of the run ``run``: made for the entry, so no other entry
    has it."""
    return path.parent / f"{STAGING}{run}" / f"{path.name}_{entry.number}"


def remove_staged(staged: Path, placement: data_cache.Placement) -> bool:
    """Remove a folder in the staging folder of the run, where no other actor has a name to replace, through the run's placement, and say whether nothing is
    left at its name."""
    data_cache.remove_tree(staged, placement)
    return proven_absent(staged)


def rename_noreplace(source: Path, target: Path) -> None:
    """Move ``source`` to ``target`` in one call that fails with ``FileExistsError`` when anything is at ``target``, an empty folder too: ``renameat2`` with
    ``RENAME_NOREPLACE`` on Linux, ``renamex_np`` with ``RENAME_EXCL`` on macOS. Where neither exists it moves nothing and raises ``OSError`` (ENOSYS)."""
    library = ctypes.CDLL(None, use_errno=True)
    old, new = os.fsencode(source), os.fsencode(target)
    if sys.platform == "darwin" and hasattr(library, "renamex_np"):
        result = library.renamex_np(old, new, RENAME_EXCL)
    elif sys.platform.startswith("linux") and hasattr(library, "renameat2"):
        result = library.renameat2(AT_FDCWD, old, AT_FDCWD, new, RENAME_NOREPLACE)
    else:
        raise OSError(errno.ENOSYS, "no rename that refuses an existing name is there")
    if result != 0:
        code = ctypes.get_errno()
        raise (FileExistsError(code, os.strerror(code)) if code == errno.EEXIST else OSError(code, os.strerror(code)))


# The standard error of each command that ``local_docker`` ran. No answer of the adapter carries it, so a runner scans this list after its cleanup, with the
# markers that it knows by then. It is never saved. A run on the Docker step gate keeps its own (``GateState.errors``).
LOCAL_DOCKER_ERRORS: list[str] = []


def docker_answer(code: int, out: str, err: str) -> tuple[int, str]:
    """The exit code and the output that a check of a Docker command may read, from its whole reply. A command that wrote anything to standard error is no
    answer (exit 1 and no output, or its own exit code when that is not 0): a diagnostic there can say that the reply was cut."""
    if err:
        return code or 1, ""
    return code, out


class TwoStreams:
    """The one Docker adapter of the runners (lead rule E6(3)): ``apart`` runs one command and gives its exit code, standard output and standard error, which
    the name read (``name_free``) and the proof of an owner (``owner_shown``) take as they are. Called as a ``Docker``, a command that wrote anything to
    standard error is no answer (exit 1 and no output, or its own exit code when that is not 0): a diagnostic there can say that a listing was cut."""

    def __init__(self, apart: Callable[..., tuple[int, str, str]]) -> None:
        self.apart = apart

    def __call__(self, words: list[str], *seconds: float) -> tuple[int, str]:
        # ``seconds``: the most that the command may take, for an adapter of a teardown budget (``slot_teardown.Within``).
        return docker_answer(*self.apart(words, *seconds))


class Gated(TwoStreams):
    """The cleaner's Docker of the Docker step gate (``docker_gate.GateDocker``): its reads, and its typed stop or removal of one entry."""

    def destroy(self, entry: Entry, verb: str, identity: str | None = None) -> tuple[int, str]:
        raise NotImplementedError


def replies_apart(docker: Docker) -> Reader:
    """The reader of ``docker``: its own ``apart`` (``TwoStreams``), or, for a ``docker`` that keeps no error text (a test's stand-in engine), its replies
    with none."""
    if isinstance(docker, TwoStreams):
        return docker.apart

    def call(words: list[str]) -> tuple[int, str, str]:
        code, out = docker(words)
        return code, out, ""

    return call


# Rules M4.1(d) and M4.2: the kinds of the run's own data (its inputs, its folders, its volumes and its catalog references), which go only after every
# registered container of the run is proved absent (``Cleaner.containers_gone``).
OWN_DATA_KINDS = frozenset({"folder", "volume", HOST_FOLDER, *REFERENCE_KINDS})

# Rule M4.1(a): the variables of a process's environment that select the Docker daemon of a command.
TLS_VARIABLES = ("DOCKER_TLS", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH")
DOCKER_TARGET_VARIABLES = ("DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", *TLS_VARIABLES)


# The name of a variable that a run declares, and those that no run declares: Compose and Docker read their own, and the context sets the path and the home.
VARIABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
RESERVED = re.compile(r"COMPOSE_.*|DOCKER_.*|PATH|HOME")
# The name of a Docker context in the CLI's own form, so no text of a configuration file can stand where an option belongs.
CONTEXT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,254}")
# The Docker CLI's built-in context, which has no record of its own, and the endpoint that it names with no variable set.
DEFAULT_CONTEXT = "default"
DEFAULT_ENDPOINT = "unix:///var/run/docker.sock"
# A concrete endpoint: a scheme and an address, with no space, so the value is one word of a command line and no option. It is the form that a record of an
# earlier run may hold.
ENDPOINT = re.compile(r"(?:unix|tcp|ssh|npipe|fd)://[^\x00-\x20]+")
# The one kind of endpoint that a run uses (owner, Dec 16 2026: no TLS support): a Unix socket of this computer, by its whole path.
LOCAL_ENDPOINT = re.compile(r"unix:///[^\x00-\x20]+")
NOT_LOCAL = "the Docker endpoint is no local Unix socket, and a run uses no other: name the daemon by unix:// and the whole path of its socket"
NO_TLS = "a run uses no TLS settings: unset DOCKER_TLS, DOCKER_TLS_VERIFY and DOCKER_CERT_PATH, and name a local Unix socket"


class DaemonUnresolved(RuntimeError):
    """No concrete endpoint of the run's Docker daemon can be resolved, so the run names no daemon and sends no Docker command (failure mode 28)."""


class DaemonChanged(RuntimeError):
    """A Docker command of an earlier run's registry was about to go to another daemon than the one that the registry records (failure mode 28)."""


class DaemonUnknown(LookupError):
    """A registry from before the endpoint was recorded holds Docker names, and nothing says which daemon holds them (failure mode 28)."""


class DaemonRefused(LookupError):
    """A kept registry records an endpoint that is no local Unix socket, so its teardown is refused with nothing asked and nothing removed (failure mode 28)."""


# What a runner's teardown says of a ``DaemonUnknown``: nothing was asked of any daemon.
DAEMON_UNKNOWN = (
    "nothing was removed: the run's registry records no Docker endpoint (a run from before the endpoint was recorded), so no daemon is known to hold what it "
    "kept. Run the teardown again with DOCKER_HOST set to the endpoint of the daemon that holds it, or remove it there by hand\n"
)


def document_of(path: Path, what: str) -> dict[str, Any]:
    """The one JSON object of a file of the Docker CLI's configuration, or ``DaemonUnresolved``."""
    try:
        document = strict_document(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise DaemonUnresolved(f"{what} cannot be read") from error
    if not isinstance(document, dict):
        raise DaemonUnresolved(f"{what} is not one object")
    return document


def there(path: Path, what: str) -> bool:
    """Whether anything is at ``path``. Only a path that provably holds nothing is not there: any other failure to look is ``DaemonUnresolved``, never an
    absence (failure mode 28)."""
    try:
        os.lstat(path)
    except FileNotFoundError:
        return False
    except OSError as error:
        raise DaemonUnresolved(f"{what} cannot be read") from error
    return True


def configured_context(folder: str) -> str:
    """The name of the context that the Docker CLI's configuration in ``folder`` selects: the default one when the folder holds no configuration or the
    configuration selects none. A configuration that cannot be read, or that selects something that is no context name, is ``DaemonUnresolved``."""
    path = Path(folder, "config.json")
    if not there(path, "the Docker CLI's configuration"):
        return DEFAULT_CONTEXT
    name = document_of(path, "the Docker CLI's configuration").get("currentContext")
    if name is None or name == "":
        return DEFAULT_CONTEXT
    if not isinstance(name, str) or CONTEXT_NAME.fullmatch(name) is None:
        raise DaemonUnresolved("the Docker CLI's configuration selects something that is no context name")
    return name


def context_endpoint(folder: str, name: str) -> str:
    """The endpoint of the Docker context ``name`` of the configuration folder ``folder``, from the context's own record (the CLI keeps it under the SHA-256
    of the name). A context with TLS files of its own is refused: its endpoint alone would not reach its daemon."""
    if CONTEXT_NAME.fullmatch(name) is None:
        raise DaemonUnresolved("the selected Docker context has no context name")
    key = hashlib.sha256(name.encode()).hexdigest()
    endpoints = document_of(Path(folder, "contexts", "meta", key, "meta.json"), "the record of the selected Docker context").get("Endpoints")
    docker = endpoints.get("docker") if isinstance(endpoints, dict) else None
    host = docker.get("Host") if isinstance(docker, dict) else None
    if not isinstance(host, str) or ENDPOINT.fullmatch(host) is None:
        raise DaemonUnresolved("the record of the selected Docker context names no endpoint")
    if LOCAL_ENDPOINT.fullmatch(host) is None:
        raise DaemonUnresolved(NOT_LOCAL)
    if there(Path(folder, "contexts", "tls", key, "docker"), "the TLS files of the selected Docker context"):
        raise DaemonUnresolved(NO_TLS)
    return host


def resolved_target(docker: dict[str, str], context: str, home: str) -> dict[str, str]:
    """The variables that name the run's daemon by one concrete endpoint: those of ``docker`` with ``DOCKER_HOST``, which the Docker CLI takes before any
    context. ``context`` is the context that the environment named (``DOCKER_CONTEXT``), empty for none."""
    if any(docker.get(name) for name in TLS_VARIABLES):
        raise DaemonUnresolved(NO_TLS)
    if docker.get("DOCKER_HOST"):
        if LOCAL_ENDPOINT.fullmatch(docker["DOCKER_HOST"]) is None:
            raise DaemonUnresolved(NOT_LOCAL)
        return docker
    folder = docker.get("DOCKER_CONFIG") or (f"{home}/.docker" if home else "")
    if not context and not folder:
        raise DaemonUnresolved("neither HOME nor DOCKER_CONFIG names the folder of the Docker CLI's configuration, so the daemon that it selects is not known")
    name = context or configured_context(folder)
    if name != DEFAULT_CONTEXT:
        if not folder:
            raise DaemonUnresolved("neither HOME nor DOCKER_CONFIG names the folder that holds the record of the selected Docker context")
        return {**docker, "DOCKER_HOST": context_endpoint(folder, name)}
    return {**docker, "DOCKER_HOST": DEFAULT_ENDPOINT}


@dataclass(frozen=True)
class RunContext:
    """Rules M4.1(a), M4.2 and M4.4: the one Docker daemon of a run and the closed environment of its commands, resolved once (``resolve``) and the only source
    of the environment of a launch, a cleanup and a read-back. It holds the program path, the home folder, the variables that select the daemon
    (``DOCKER_TARGET_VARIABLES``, of them ``DOCKER_HOST`` with the concrete endpoint and never ``DOCKER_CONTEXT``) and the variables that the run declares. No
    other variable of the process reaches a command, and a run declares no ``COMPOSE_*`` or ``DOCKER_*`` variable, ``PATH`` or ``HOME``. ``unresolved`` says
    why no endpoint could be resolved: such a context gives no environment for any command (failure mode 28)."""

    path: str
    home: str
    docker: tuple[tuple[str, str], ...] = ()
    declared: tuple[tuple[str, str], ...] = ()
    unresolved: str = ""
    # Whether ``DOCKER_HOST`` of the process named the endpoint: the one way to name the daemon of a registry that records none (``for_teardown``).
    named: bool = field(default=False, compare=False)

    def __post_init__(self) -> None:
        if not self.path or not self.home or "\0" in self.path + self.home:
            raise ValueError("the run context has a path and a home folder")
        for name, value in self.declared:
            if not isinstance(name, str) or VARIABLE.fullmatch(name) is None:
                raise ValueError("a declared variable is not a plain value of its kind")
            if RESERVED.fullmatch(name) or not isinstance(value, str) or "\0" in value:
                raise ValueError("a run declares no Compose, Docker, path or home variable, and its values are text with no null")
        if len({name for name, _ in self.declared}) != len(self.declared):
            raise ValueError("a run declares a variable once")

    @classmethod
    def resolve(cls, environ: Mapping[str, str] | None = None) -> RunContext:
        """The context of a run that starts with ``environ`` (this process's environment when none). The daemon is resolved now to one concrete endpoint:
        ``DOCKER_HOST`` when it is set, else the endpoint of the context that ``DOCKER_CONTEXT`` names, else that of the context that the Docker CLI's
        configuration selects now, else that of the default context (``resolved_target``)."""
        source = os.environ if environ is None else environ
        path, home = source.get("PATH") or "/usr/bin:/bin", source.get("HOME") or "/"
        docker = {name: source[name] for name in DOCKER_TARGET_VARIABLES if source.get(name)}
        context = docker.pop("DOCKER_CONTEXT", "")
        try:
            return cls(path, home, tuple(sorted(resolved_target(docker, context, source.get("HOME") or "").items())), named=bool(source.get("DOCKER_HOST")))
        except DaemonUnresolved as error:
            docker.pop("DOCKER_HOST", None)
            return cls(path, home, tuple(sorted(docker.items())), unresolved=str(error))

    def endpoint(self) -> str:
        """The concrete endpoint of the run's daemon, or ``DaemonUnresolved``."""
        self._usable()
        host = dict(self.docker).get("DOCKER_HOST", "")
        if not host:
            raise DaemonUnresolved("the run context names no Docker endpoint")
        return host

    def _usable(self) -> None:
        """Refuse a context that resolved no endpoint, one whose endpoint is no local Unix socket and one with TLS settings."""
        if self.unresolved:
            raise DaemonUnresolved(self.unresolved)
        variables = dict(self.docker)
        if any(name in variables for name in TLS_VARIABLES):
            raise DaemonUnresolved(NO_TLS)
        if "DOCKER_HOST" in variables and LOCAL_ENDPOINT.fullmatch(variables["DOCKER_HOST"]) is None:
            raise DaemonUnresolved(NOT_LOCAL)

    def for_teardown(self, registry: Registry) -> RunContext:
        """This context for the later teardown of the run of ``registry``: on the endpoint that the run recorded, whatever this process resolved. A registry
        of Docker names with no recorded endpoint is taken only on an endpoint that this process's own ``DOCKER_HOST`` names, the default socket too
        (``DaemonUnknown`` else). A registry that records an endpoint which is no local Unix socket is taken on no endpoint at all (``DaemonRefused``)."""
        recorded = registry.daemon()
        if recorded is not None and LOCAL_ENDPOINT.fullmatch(recorded) is None:
            raise DaemonRefused(f"nothing was removed: the run's registry records an endpoint that is refused. {NOT_LOCAL}")
        here = "" if self.unresolved else dict(self.docker).get("DOCKER_HOST", "")
        if recorded is None:
            if registry.entries(*DOCKER_KINDS) and not (here and self.named):
                raise DaemonUnknown("the registry holds Docker names and records no endpoint")
            return self
        if recorded == here and not any(key in TLS_VARIABLES for key, _ in self.docker):
            return self
        kept = {key: value for key, value in self.docker if key == "DOCKER_CONFIG"}
        return replace(self, docker=tuple(sorted({**kept, "DOCKER_HOST": recorded}.items())), unresolved="")

    def declaring(self, variables: Mapping[str, str]) -> RunContext:
        """This context with the variables that one run, or one command of it, declares."""
        return replace(self, declared=tuple(sorted({**dict(self.declared), **variables}.items())))

    def environment(self) -> tuple[tuple[str, str], ...]:
        """The closed environment of a command, in name order. A context that resolved no endpoint gives none (``DaemonUnresolved``)."""
        self._usable()
        return tuple(sorted([("PATH", self.path), ("HOME", self.home), *self.docker, *self.declared]))

    def onto(self, base: Mapping[str, str]) -> dict[str, str]:
        """``base``, the environment that a deploy builds for its own program, without any variable that selects a daemon and with this run's daemon."""
        self._usable()
        return {**{name: value for name, value in base.items() if name not in DOCKER_TARGET_VARIABLES}, **dict(self.docker)}


# The run's context, resolved once as the runner's process starts: one process runs one run.
CONTEXT = RunContext.resolve()


def docker_env(base: Mapping[str, str] | None = None, *, declared: Mapping[str, str] | None = None) -> dict[str, str]:
    """The environment of one command of the run: the closed environment of the run's context (``CONTEXT``) with the variables that the command ``declared``.
    With ``base``, the environment of a deploy instead: ``base`` on the run's daemon (``RunContext.onto``). A cleanup and a read-back give no ``base``."""
    if base is None:
        return dict(CONTEXT.declaring(declared or {}).environment())
    if declared:
        raise ValueError("a deploy's environment holds its own variables")
    return CONTEXT.onto(base)


def local_docker(timeout: float) -> TwoStreams:
    """The ``docker`` of this computer: each command through the gate's one launcher (``proven_gate.launch``) on the run's one target
    (``docker_env``), under ``timeout``, both streams as the process wrote them (``TwoStreams``). The standard error of each command goes to
    ``LOCAL_DOCKER_ERRORS``."""

    def call(words: list[str]) -> tuple[int, str, str]:
        # Imported here: the gate imports this module.
        from tests.fast import proven_gate

        code, out, err = proven_gate.launch(["docker", *words], timeout=timeout, env=docker_env())
        LOCAL_DOCKER_ERRORS.append(err)
        return code, out, err

    return TwoStreams(call)


def local_reader(timeout: float) -> Reader:
    """The ``docker`` of this computer as a reader that gives standard error apart (``local_docker``, looked up at each call)."""
    return lambda words: replies_apart(local_docker(timeout))(words)


def command_reader(run: Callable[..., Any], timeout: float) -> Reader:
    """A reader of ``docker`` through ``run``, a runner's own launcher (``scripts.process.run_command`` as the runner imported it): the exit code, standard
    output and standard error of each command on the run's one target (``docker_env``), under ``timeout``."""

    def call(words: list[str]) -> tuple[int, str, str]:
        done = run("docker", words, timeout=timeout, env=docker_env())
        return done.returncode, done.stdout, done.stderr

    return call


class Journal:
    """The teardown journal of one run, ``journal.jsonl`` of its run folder: one fixed line for each step, on disk before the next step. ``steps`` are the step
    names that the runner's source writes."""

    def __init__(self, folder: Path, steps: Collection[str]) -> None:
        self.path = folder / JOURNAL_FILE
        self.steps = frozenset(steps)
        data_cache.keep(folder)
        create_file(self.path)

    def append(self, step: str, ok: bool, *, check: bool = False) -> None:
        """Record that ``step`` ran and whether it held; ``check`` marks a step whose result is part of the verdict."""
        if step not in self.steps or type(ok) is not bool or type(check) is not bool:
            raise ValueError("a journal line is a step name of the source and true or false")
        append_line(self.path, {"step": str(step), "ok": ok, "check": check})

    def read(self) -> list[tuple[str, bool, bool]]:
        lines = read_lines(self.path)
        found = [(line.get("step"), line.get("ok"), line.get("check")) for line in lines]
        if not all(step in self.steps and type(ok) is bool and type(check) is bool for step, ok, check in found):
            raise ValueError("a journal line is not of the journal's form")
        return [(str(step), bool(ok), bool(check)) for step, ok, check in found]

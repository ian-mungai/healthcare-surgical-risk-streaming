"""Ansible module: judge one reading of ``k3s secrets-encrypt status`` from the whole of its output (lead rule C11).

``printed`` and ``rc`` are the command's standard output and exit status. The output is parsed only by the shared declaration of the reply
(``module_utils/k3s_status.py``). The result's ``unconfigured`` is true only for a successful command whose whole output is the line of a cluster with no
encryption configuration; the role restarts k3s only then. With ``require: encrypted`` the module fails, with fixed text that holds none of the output,
unless the reading is whole, the command succeeded, encryption is enabled, the rotation stage is ``start`` or ``reencrypt_finished`` and every server's
hash matches. It writes nothing and runs on the host's Python with the standard library only.
"""

from __future__ import annotations

from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.k3s_status import UNCONFIGURED, encrypted, parsed_status
from ansible.module_utils.reply_schema import ReplyError

REFUSAL = (
    "k3s secret encryption at rest is not on, a key rotation is in progress or a server's hash differs. "
    "The check of the `k3s secrets-encrypt status` output failed. The output is not shown, since k3s can print paths and error text in it."
)


def main() -> None:
    module = AnsibleModule(
        argument_spec={
            "printed": {"type": "str", "required": True, "no_log": True},
            "rc": {"type": "int", "required": True},
            "require": {"type": "str", "choices": ["nothing", "encrypted"], "default": "nothing"},
        },
        supports_check_mode=True,
    )
    reading = None
    if module.params["rc"] == 0:
        try:
            reading = parsed_status(module.params["printed"])
        except ReplyError:
            reading = None
    unconfigured = reading is not None and reading["Encryption Status"] == UNCONFIGURED
    if module.params["require"] == "encrypted" and not (reading is not None and encrypted(reading)):
        module.fail_json(msg=REFUSAL)
    module.exit_json(changed=False, unconfigured=unconfigured)


if __name__ == "__main__":
    main()

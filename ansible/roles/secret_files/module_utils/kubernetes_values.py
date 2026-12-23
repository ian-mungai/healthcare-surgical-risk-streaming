"""The forms of the values that the Kubernetes API prints, shared by every reader of the setup step that takes them (lead rule C11).

A value counts only in the one text that the API gives for it, so another text for the same meaning is no value of the API:

- ``canonical_network``: an address range (an ``ipBlock``'s ``cidr`` or ``except``) in its canonical text, no host bit set and no zone (an interface
  name after ``%`` names a place on one host and is no range of the API); two ranges are compared with no zone;
- ``strict_subnet``: a range that is part of another of the same address family and not all of it, as an ``except`` of an ``ipBlock`` must be;
- ``canonical_base64``: a Secret's data value as the padded standard base64 that the API prints for its bytes (decoded and encoded again it gives the same
  text, so ``YR==``, which decodes to the bytes of ``YQ==``, is refused).

It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import base64
import binascii
import ipaddress

# The text of padded standard base64, which a reply's declaration can require before the value is decoded.
BASE64 = r"(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?"

Network = ipaddress.IPv4Network | ipaddress.IPv6Network


def canonical_network(text: str) -> Network | None:
    """The range of a text that is exactly its canonical form with no zone, or None."""
    if "%" in text:
        return None
    try:
        found = ipaddress.ip_network(text, strict=False)
    except ValueError:
        return None
    return found if str(found) == text else None


def strict_subnet(part: Network, whole: Network) -> bool:
    """Whether ``part`` lies inside ``whole``, in the same address family, and is not all of it. The ranges are compared by their addresses and prefix
    lengths alone, so two ranges that differ only by a zone are the same range and neither is a strict subnet of the other."""
    if part.version != whole.version or part.prefixlen <= whole.prefixlen:
        return False
    return int(whole.network_address) <= int(part.network_address) <= int(part.broadcast_address) <= int(whole.broadcast_address)


def canonical_base64(value: str) -> bool:
    """Whether a value is exactly the padded standard base64 text that the API prints for its bytes."""
    try:
        return base64.b64encode(base64.b64decode(value, validate=True)).decode() == value
    except (binascii.Error, ValueError):
        return False

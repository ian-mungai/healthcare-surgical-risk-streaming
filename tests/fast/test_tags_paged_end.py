"""The last page of a Nessie list names no further page: a page that says ``hasMore`` is false and still gives a token is refused.

Failure mode covered here: a reply that ends the list and also names a next page is half of a longer list or a server in another state; taking it as the
end would read a cut list as whole.
"""

from __future__ import annotations

import unittest
from typing import Any
from unittest import mock

from scripts.stack.nessie import NessieError, paged


def read(page: dict[str, Any]) -> list[dict[str, Any]]:
    client = mock.Mock()
    client.request.return_value = page
    return paged(client, "/trees", "references")


class LastPage(unittest.TestCase):
    def test_a_last_page_that_still_gives_a_token_is_refused(self) -> None:
        for token in ("1", ""):
            with self.subTest(token=token), self.assertRaises(NessieError):
                read({"references": [], "hasMore": False, "token": token})

    def test_control_a_last_page_with_no_token_ends_the_list(self) -> None:
        self.assertEqual([{"name": "a"}], read({"references": [{"name": "a"}], "hasMore": False}))
        self.assertEqual([], read({"references": [], "hasMore": False, "token": None}))


if __name__ == "__main__":
    unittest.main()

import os
import unittest
from unittest.mock import Mock, patch

from helpers import x


class TweetSearchTest(unittest.TestCase):
    def setUp(self):
        for mock in (patch.dict(os.environ, {"X_API_KEY": "legacy"}, clear=True),
                     patch.object(x, "TARGET_ACCOUNTS", ["test_user"]),
                     patch.object(x.requests, "get")):
            self.get = mock.start()
            self.addCleanup(mock.stop)
        self.get.return_value.json.return_value = {}

    def test_search_preserves_window_and_stops_a_cursor_cycle(self):
        os.environ["ALPHA_BLIPBIRD_API_KEY"] = " fresh "
        self.get.side_effect = [
            Mock(status_code=200, json=Mock(return_value={
                "tweets": [{"id": id_}], "has_next_page": True, "next_cursor": cursor,
            })) for id_, cursor in (("1", "A"), ("2", "B"), ("3", "A"))
        ]
        self.assertEqual([row["id"] for row in x.get_tweets()], ["1", "2", "3"])
        calls = self.get.call_args_list
        self.assertEqual([c.kwargs["params"].get("cursor") for c in calls], [None, "A", "B"])
        for call in calls:
            self.assertEqual(call.args[0], "https://api.blipbird.com/twitter/tweet/advanced_search")
            self.assertEqual(call.kwargs["headers"]["X-API-Key"], "fresh")
            self.assertFalse(call.kwargs["allow_redirects"])
            self.assertIn("from:test_user since:", call.kwargs["params"]["query"])
            self.assertEqual(call.kwargs["params"]["queryType"], "Latest")

    def test_error_does_not_switch_to_the_other_key(self):
        os.environ["ALPHA_BLIPBIRD_API_KEY"] = "new"
        self.get.return_value.status_code = 429
        self.assertEqual(x.get_tweets(), [])
        self.get.assert_called_once()
        self.get.return_value.json.assert_not_called()

    def test_legacy_410_stops_the_batch(self):
        x.TARGET_ACCOUNTS = ["one", "two"]
        self.get.return_value.status_code = 410
        self.assertEqual(x.get_tweets(), [])
        self.get.assert_called_once()
        self.assertTrue(self.get.call_args.args[0].startswith("https://api.twitterapi.io/"))
        self.assertEqual(self.get.call_args.kwargs["headers"]["X-API-Key"], "legacy")

    def test_missing_keys_skip_search(self):
        os.environ.clear()
        self.assertEqual(x.get_tweets(), [])
        self.get.assert_not_called()

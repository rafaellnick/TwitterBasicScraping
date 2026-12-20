import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import fetch


def page(cursor="next"):
    return Mock(status_code=200, json=Mock(return_value={
        "tweets": [{"id": "1234567890123456789", "text": "sample"}],
        "has_next_page": True, "next_cursor": cursor,
    }))


@patch.dict(os.environ, BLIPBIRD_API_KEY="new")
@patch("time.sleep")
@patch.object(fetch.requests, "get")
class SamplingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)

    def collect(self, pages=None):
        fetch.buscar_amostra_temporal(3, "2025-10-27", "2025-11-27", blipbird_pages=pages)

    def test_random_mode_has_a_request_limit_across_samples(self, get, sleep):
        get.return_value = page()
        with patch("builtins.input", return_value="1"), self.assertRaisesRegex(SystemExit, "Limite"):
            self.collect(2)
        self.assertEqual(get.call_count, 2)
        self.assertEqual(get.call_args.args[0], "https://api.blipbird.com/twitter/tweet/advanced_search")
        self.assertEqual(get.call_args.kwargs["headers"], {"X-API-Key": "new"})
        self.assertFalse(get.call_args.kwargs["allow_redirects"])
        self.assertNotIn("limit", get.call_args.kwargs["params"])
        self.assertIn("1234567890123456789", next(Path().glob("*_blipbird.csv")).read_text())

    def test_sequential_cursor_cycle(self, get, sleep):
        get.return_value = page("+/=")
        with patch("builtins.input", return_value="2"), self.assertRaisesRegex(SystemExit, "Cursor"):
            self.collect(10)
        self.assertEqual(get.call_count, 2)
        self.assertEqual(get.call_args.kwargs["params"]["cursor"], "+/=")

    def test_legacy_410_is_terminal(self, get, sleep):
        get.return_value = Mock(status_code=410)
        with patch("builtins.input", side_effect=["legacy", "1"]), self.assertRaisesRegex(SystemExit, "410"):
            self.collect()
        get.assert_called_once()
        self.assertEqual(get.call_args.args[0], fetch.BASE_URL)
        self.assertEqual(get.call_args.kwargs["headers"], {"X-API-Key": "legacy"})

    def test_missing_key(self, get, sleep):
        with patch.dict(os.environ, BLIPBIRD_API_KEY=""), self.assertRaises(SystemExit):
            self.collect(1)
        get.assert_not_called()

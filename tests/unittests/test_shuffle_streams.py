import unittest
from types import SimpleNamespace
from unittest.mock import patch

from tap_pipedrive.tap import PipedriveTap, shuffle_streams
from test_tap_sync_coverage import _DummyStream, _catalog_with_selected


def _streams(*names):
    return [SimpleNamespace(schema=name) for name in names]


class TestShuffleStreams(unittest.TestCase):
    def test_moves_current_stream_to_front_and_wraps(self):
        result = shuffle_streams(_streams("a", "b", "c", "d"), "c")
        self.assertEqual([s.schema for s in result], ["c", "d", "a", "b"])

    def test_first_stream_keeps_order(self):
        result = shuffle_streams(_streams("a", "b", "c"), "a")
        self.assertEqual([s.schema for s in result], ["a", "b", "c"])

    def test_unknown_stream_keeps_order(self):
        result = shuffle_streams(_streams("a", "b", "c"), "zzz")
        self.assertEqual([s.schema for s in result], ["a", "b", "c"])


class TestDoSyncResumeOrder(unittest.TestCase):
    @patch("tap_pipedrive.tap.singer.write_state")
    @patch("tap_pipedrive.tap.PipedriveTap.do_paginate")
    def test_resume_starts_at_currently_syncing_and_wraps(self, mock_paginate, _write_state):
        tap = PipedriveTap({"api_token": "x", "start_date": "2024-01-01T00:00:00Z"},
                           {"bookmarks": {}, "currently_syncing": "b"})
        tap.streams = [_DummyStream(name) for name in ("a", "b", "c")]

        tap.do_sync(_catalog_with_selected("a", "b", "c"))

        synced = [call.args[0].schema for call in mock_paginate.call_args_list]
        self.assertEqual(synced, ["b", "c", "a"])
        self.assertNotIn("currently_syncing", tap.state)

if __name__ == "__main__":
    unittest.main()

from base import PipedriveBaseTest
from tap_tester.base_suite_tests.interrupted_sync_test import InterruptedSyncTest
from tap_tester.logger import LOGGER

class PipedriveInterruptedSyncTest(InterruptedSyncTest, PipedriveBaseTest):
    """
    Verify the tap recovers from an interrupted sync (SAC-32664).

    On resume the tap rotates its stream order so the interrupted stream syncs first (from its
    bookmark), then the not-yet-synced streams, then the already-completed streams re-synced
    from their saved bookmarks. The generic assertions, including the stream sync order, come
    from InterruptedSyncTest; only the tap-specific state manipulation lives here.

    NOTE (SAC-25987): activity_types, stages, filters, pipelines and most of deal_fields have a
    null update_time (Pipedrive default/system entities) and so behave as FULL_TABLE despite
    being INCREMENTAL. They are excluded here because the base suite parses every record's
    replication key. Tracked in the bug card.
    """

    # Stream to simulate the interruption on. It must have at least one stream before it and
    # one after it (in TAP_STREAM_ORDER) among streams_to_test so every branch of the resume
    # logic (completed / interrupted / pending) is exercised.
    INTERRUPTED_STREAM = 'organizations'

    _manipulated_state = None

    @staticmethod
    def name():
        return "tap_tester_pipedrive_interrupted_sync_test"

    def streams_to_test(self):
        streams_to_exclude = {
            # SAC-25987: null replication keys, see class docstring
            'activity_types', 'stages', 'filters', 'pipelines', 'deal_fields',
            # RecentsStream: /v1/recents?since_timestamp is exclusive, so the record holding the
            # bookmark value is never re-emitted and inclusive bookmark assertions cannot hold
            'users', 'files',
            # dealflow bookmarks as min(max log_time, sync start - 3h) (tap.py), so the framework's
            # "bookmark == max replication value" and "state unchanged between syncs" assertions
            # cannot hold. Needs a dedicated test or framework support for a sliding bookmark.
            'dealflow',
            # SAC-32829: catalogued FULL_TABLE but PipedriveIterStream writes a deal_update_time
            # bookmark for it, failing the no-bookmark assertion in test_full_replication_streams
            'deal_products',
        }
        return self.streams_with_data() - streams_to_exclude

    def completed_streams(self):
        ordered_streams = [stream for stream in self.TAP_STREAM_ORDER
                           if stream in self.streams_to_test()]
        return set(ordered_streams[:ordered_streams.index(self.INTERRUPTED_STREAM)])

    def manipulate_state(self):
        """
        Build the state an interruption on INTERRUPTED_STREAM would leave behind, derived
        from the first sync so it tracks the data in the account:
          - completed incremental streams keep the bookmark written by the first sync
          - completed full table streams remain bookmark-free
          - the interrupted stream gets the median distinct replication key value seen
          - streams after it have no bookmark
        The explicit completed_streams() hook tells the framework about completed full table
        streams even though they cannot be represented by bookmark keys in state.
        """
        if self._manipulated_state is None:
            ordered_streams = [stream for stream in self.TAP_STREAM_ORDER
                               if stream in self.streams_to_test()]
            interrupted_index = ordered_streams.index(self.INTERRUPTED_STREAM)
            completed_streams = self.completed_streams()
            assert completed_streams and ordered_streams[interrupted_index + 1:], \
                "INTERRUPTED_STREAM must have streams before and after it in streams_to_test"

            bookmarks = {stream: self.first_sync_state['bookmarks'][stream]
                         for stream in completed_streams
                         if self.expected_replication_method(stream) == self.INCREMENTAL}

            replication_key = next(iter(self.expected_replication_keys(self.INTERRUPTED_STREAM)))
            values = sorted({
                self.parse_date(record['data'][replication_key]).strftime("%Y-%m-%dT%H:%M:%SZ")
                for record in self.first_sync_records.get(self.INTERRUPTED_STREAM, {}).get('messages', [])
                if record.get('action') == 'upsert' and record['data'].get(replication_key)
            })
            assert values, "No records with a replication key for {}".format(self.INTERRUPTED_STREAM)
            bookmarks[self.INTERRUPTED_STREAM] = {replication_key: values[len(values) // 2]}

            PipedriveInterruptedSyncTest._manipulated_state = {
                'currently_syncing': self.INTERRUPTED_STREAM,
                'bookmarks': bookmarks,
            }
            LOGGER.info("Simulated interrupted state: %s", self._manipulated_state)

        return self._manipulated_state

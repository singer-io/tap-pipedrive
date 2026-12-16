from datetime import timedelta

from tap_tester import connections, runner
from tap_tester.logger import LOGGER

from base import PipedriveBaseTest


class PipedriveStartDateTest(PipedriveBaseTest):
    """
    Verify streams respect (or correctly ignore) the configured start_date.

    The tap-tester StartDateTest is not used here: it needs every stream to have records both
    before and after a second start date (sync 1 count > sync 2 count > 0). The seeded account
    has a handful of records per stream, all modified within a few days of each other, so no
    start_date_2 can split them. Instead this test verifies what can be verified with the data:
      INCREMENTAL streams
        - a start_date before all records replicates every record, none older than start_date
        - a start_date after all records replicates nothing
      FULL_TABLE streams
        - the same records are replicated regardless of start_date
    """

    @staticmethod
    def name():
        return "tap_tester_pipedrive_start_date_test"

    @staticmethod
    def streams_to_selected_fields():
        # Required by BaseCase.perform_and_verify_table_and_field_selection; {} selects all fields
        return {}

    def streams_to_test(self):
        streams_to_exclude = {
            # SAC-25987: null update_time on default entities, behave as FULL_TABLE
            'activity_types', 'stages', 'filters', 'pipelines', 'deal_fields',
            # RecentsStream: /v1/recents?since_timestamp is exclusive
            'users',
            # dealflow bookmarks as min(max log_time, sync start - 3h); records are emitted
            # relative to a 3h lookback rather than start_date alone
            'dealflow',
            # SAC-32829: catalogued FULL_TABLE but parent deals are filtered by start_date via
            # deal_update_time, so it behaves as neither
            'deal_products',
        }
        return self.streams_with_data() - streams_to_exclude

    def incremental_streams(self):
        return {stream for stream in self.streams_to_test()
                if self.expected_replication_method(stream) == self.INCREMENTAL}

    def full_table_streams(self):
        return self.streams_to_test() - self.incremental_streams()

    def run_sync_with_start_date(self, start_date):
        self.start_date = start_date
        conn_id = connections.ensure_connection(self)
        found_catalogs = self.run_and_verify_check_mode(conn_id)
        test_catalogs = [catalog for catalog in found_catalogs
                         if catalog.get('stream_name') in self.streams_to_test()]
        self.perform_and_verify_table_and_field_selection(conn_id, test_catalogs)
        record_count = self.run_sync_mode(conn_id)
        return record_count, runner.get_records_from_target_output()

    def primary_keys(self, stream, records):
        return {tuple(record['data'][pk] for pk in self.expected_primary_keys(stream))
                for record in records.get(stream, {}).get('messages', [])
                if record.get('action') == 'upsert'}

    def test_run(self):
        ##########################################################################
        # Sync 1: start_date before all data
        ##########################################################################
        early_start_date = PipedriveBaseTest.start_date
        count_1, records_1 = self.run_sync_with_start_date(early_start_date)
        early_start_dt = self.parse_date(early_start_date)

        max_replication_dt = None
        for stream in self.incremental_streams():
            with self.subTest(stream=stream, start_date=early_start_date):
                replication_key = next(iter(self.expected_replication_keys(stream)))
                values = [record['data'][replication_key] for record in
                          records_1.get(stream, {}).get('messages', [])
                          if record.get('action') == 'upsert' and record['data'].get(replication_key)]
                LOGGER.info("%s: %d records, %s range %s .. %s", stream, count_1.get(stream, 0),
                            replication_key, min(values, default=None), max(values, default=None))

                # Verify every record is at or after start_date
                self.assertGreater(count_1.get(stream, 0), 0, msg=f"No records for {stream}")
                for value in values:
                    self.assertGreaterEqual(self.parse_date(value), early_start_dt,
                                            msg=f"{stream} record {value} is older than start_date {early_start_date}")

                stream_max = max(self.parse_date(value) for value in values)
                max_replication_dt = stream_max if max_replication_dt is None else max(max_replication_dt, stream_max)

        for stream in self.full_table_streams():
            with self.subTest(stream=stream, start_date=early_start_date):
                self.assertGreater(count_1.get(stream, 0), 0, msg=f"No records for {stream}")

        ##########################################################################
        # Sync 2: start_date after all incremental data
        ##########################################################################
        late_start_date = (max_replication_dt + timedelta(days=1)).strftime(self.START_DATE_FORMAT)
        count_2, records_2 = self.run_sync_with_start_date(late_start_date)

        for stream in self.incremental_streams():
            with self.subTest(stream=stream, start_date=late_start_date):
                # Verify nothing older than start_date is replicated
                self.assertEqual(count_2.get(stream, 0), 0,
                                 msg=f"{stream} replicated records older than start_date {late_start_date}")

        for stream in self.full_table_streams():
            with self.subTest(stream=stream, start_date=late_start_date):
                # Verify full table streams ignore start_date and replicate the same records
                self.assertSetEqual(self.primary_keys(stream, records_1), self.primary_keys(stream, records_2),
                                    msg=f"Full table stream {stream} replicated different records with a later start_date")

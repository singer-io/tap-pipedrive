from base import PipedriveBaseTest
from tap_tester.base_suite_tests.sync_canary_test import SyncCanaryTest


class PipeDriveSyncTest(SyncCanaryTest, PipedriveBaseTest):
    """
    Verify a sync with all streams and fields selected completes without critical
    errors and every stream replicates at least one record.
    Assertions come from SyncCanaryTest.
    """

    @staticmethod
    def name():
        return "tap_tester_pipedrive_sync_test"

    def streams_to_test(self):
        return self.streams_with_data()

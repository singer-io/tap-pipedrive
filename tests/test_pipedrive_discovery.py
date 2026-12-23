from base import PipedriveBaseTest
from tap_tester.base_suite_tests.discovery_test import DiscoveryTest


class PipedriveDiscoveryTest(DiscoveryTest, PipedriveBaseTest):
    """
    Verify discovery produces the expected catalog with standard-conforming metadata.
    Assertions come from DiscoveryTest.
    """

    @staticmethod
    def name():
        return "tap_tester_pipedrive_discovery_test"

    def streams_to_test(self):
        # Discovery lists every stream, including those the account cannot sync
        return self.expected_stream_names()

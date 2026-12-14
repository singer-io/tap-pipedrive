from base import PipedriveBaseTest
from tap_tester.base_suite_tests.pagination_test import PaginationTest


class PipedrivePaginationTest(PaginationTest, PipedriveBaseTest):
    """
    Verify the tap pages through streams with more records than the page size (100)
    without duplicating records. Assertions come from PaginationTest.
    """

    @staticmethod
    def name():
        return "tap_tester_pipedrive_pagination_test"

    def streams_to_test(self):
        # Only streams known to exceed one page (100 records) in the test account
        return {'currency'}

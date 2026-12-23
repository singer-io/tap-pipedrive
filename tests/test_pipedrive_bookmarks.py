import unittest

from base import PipedriveBaseTest
from tap_tester.base_suite_tests.bookmark_test import BookmarkTest
from tap_tester.jira_client import JiraClient, CONFIGURATION_ENVIRONMENT

# SAC-32829: deal_products is catalogued FULL_TABLE but PipedriveIterStream writes a deal_update_time
# bookmark for it, so state contains a bookmark for a non-incremental stream. The affected tests are
# skipped until the Jira card is Done, then run automatically.
jira = JiraClient(CONFIGURATION_ENVIRONMENT)
SAC_32829_STATUS = jira.get_status_category("SAC-32829")


class PipedriveBookmarksTest(BookmarkTest, PipedriveBaseTest):
    """
    Verify incremental streams write a bookmark and the next sync respects it, and that
    full table streams do not bookmark. Assertions come from BookmarkTest.

    The framework sets the simulated bookmark to the second-highest distinct replication
    key value below the first-sync bookmark, so incremental streams under test need at
    least 3 distinct replication key values at second precision.
    """

    bookmark_format = "%Y-%m-%dT%H:%M:%SZ"
    initial_bookmarks = {}

    @staticmethod
    def name():
        return "tap_tester_pipedrive_bookmarks_test"

    def streams_to_test(self):
        streams_to_exclude = {
            # SAC-25987: null update_time on default entities, behave as FULL_TABLE
            'activity_types', 'stages', 'filters', 'pipelines', 'deal_fields',
            # RecentsStream: /v1/recents?since_timestamp is exclusive, boundary record is never re-emitted
            'users',
            # dealflow bookmarks as min(max log_time, sync start - 3h) (tap.py), so the framework's
            # "bookmark == max replication value" and "state unchanged between syncs" assertions
            # cannot hold. Needs a dedicated test or framework support for a sliding bookmark.
            'dealflow',
            # Fewer than 3 distinct update_time values in the test account. The framework sets the
            # simulated bookmark to the 2nd-highest distinct value below the first-sync bookmark
            # (calculate_new_bookmarks), so it needs >= 3 distinct values and IndexErrors otherwise.
            # organizations: 5 records but only 2 distinct timestamps (bulk-seeded).
            'deals', 'persons', 'organizations',
        }
        return self.streams_with_data() - streams_to_exclude

    @unittest.skipUnless(SAC_32829_STATUS == "done",
                         "SAC-32829 is not yet resolved (status: {})".format(SAC_32829_STATUS))
    def test_syncs_were_successful(self):
        """Run the fixed framework assertion once SAC-32829 is resolved."""
        super().test_syncs_were_successful()

    @unittest.skipUnless(SAC_32829_STATUS == "done",
                         "SAC-32829 is not yet resolved (status: {})".format(SAC_32829_STATUS))
    def test_full_table(self):
        super().test_full_table()

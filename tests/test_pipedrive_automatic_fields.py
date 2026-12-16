from base import PipedriveBaseTest
from tap_tester.base_suite_tests.automatic_fields_test import MinimumSelectionTest


class PipedriveAutomaticFieldsTest(MinimumSelectionTest, PipedriveBaseTest):
    """
    Verify that with no fields selected, only the automatic fields (primary and
    replication keys) are replicated and every stream still emits records.
    Assertions come from MinimumSelectionTest.
    """

    @staticmethod
    def name():
        return "tap_tester_pipedrive_automatic_fields_test"

    def streams_to_test(self):
        return self.streams_with_data()

    @staticmethod
    def expected_tap_behavior():
        # Enables test_records_primary_key_is_unique
        return {'primary_keys_are_unique': True}

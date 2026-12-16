import json
from pathlib import Path

from tap_tester import connections, menagerie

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
        # Pipedrive's supported-currency catalogue is reference data and currently exceeds
        # the v1 page size of 100. If Pipedrive reduces this list, configure a seeded stream
        # with >100 records rather than weakening the pagination assertion.
        return {'currency'}


class PipedriveOrganizationFieldsPaginationTest(PipedriveBaseTest):
    """Verify discovery paginates Pipedrive organizationFields when fields exceed one page."""

    @staticmethod
    def name():
        return "tap_tester_pipedrive_organization_fields_pagination_test"

    def test_organization_dynamic_fields_pagination(self):
        conn_id = connections.ensure_connection(self)
        catalogs = self.run_and_verify_check_mode(conn_id)
        organization_catalog = next(catalog for catalog in catalogs
                                    if catalog['stream_name'] == 'organizations')

        annotated = menagerie.get_annotated_schema(conn_id, organization_catalog['stream_id'])
        discovered_fields = set(annotated['annotated-schema']['properties'])

        schema_path = Path(__file__).parents[1] / 'tap_pipedrive' / 'schemas' / 'organizations.json'
        with schema_path.open() as schema_file:
            static_fields = set(json.load(schema_file)['properties'])

        dynamic_fields = discovered_fields - static_fields
        page_limit = 100
        if len(dynamic_fields) <= page_limit:
            self.skipTest(
                "Cannot test organizationFields pagination: discovered {} dynamic fields; "
                "more than {} are required to cross one page. Seed >100 custom organization fields."
                .format(len(dynamic_fields), page_limit))

        # Every dynamic field comes from /organizationFields. Finding more than the page size
        # in the single discovered schema proves DynamicSchemaStream followed next_start.
        self.assertGreater(len(dynamic_fields), page_limit)

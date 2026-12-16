from base import PipedriveBaseTest
from tap_tester.base_suite_tests.all_fields_test import AllFieldsTest


def _merge(*groups):
    merged = {}
    for group in groups:
        for stream, fields in group.items():
            merged.setdefault(stream, set()).update(fields)
    return merged


class PipedriveAllFieldsTest(AllFieldsTest, PipedriveBaseTest):
    """
    Verify that with all streams and fields selected, every selected field is replicated.
    Assertions come from AllFieldsTest.

    MISSING_FIELDS is split by cause so a tap gap is never hidden behind an API limitation.
    Both groups are tracked in the bug card.
    """

    # Declared in the schema but no longer returned by the Pipedrive API the stream now calls.
    # deals/persons/organizations/products moved to v2, which dropped these v1 fields in favour of
    # label_ids / pipeline_id / owner_id / address{} / phones[] / emails[] / is_linkable (already in
    # schema). products.selectable arrives via the v1 /productFields dynamic schema, not the static
    # JSON. Fix: prune the stale fields from the schemas / filter them from the dynamic field list.
    STALE_SCHEMA_FIELDS = {
        "deals": {"arr", "mrr", "acv", "weighted_value", "weighted_value_currency", "label",
                  "pipeline", "user_id", "product_name", "product_quantity", "product_amount",
                  "sequence_enrollment", "last_activity_date"},
        "organizations": {"label", "org_id", "picture_id", "first_char", "last_activity_date",
                          "address_formatted_address", "address_street_number", "address_route",
                          "address_sublocality", "address_locality", "address_admin_area_level_1",
                          "address_admin_area_level_2", "address_country", "address_postal_code",
                          "address_subpremise", "address_lat", "address_long"},
        "persons": {"label", "phone", "email", "im", "postal_address", "birthday", "job_title",
                    "reference_activities_count", "last_activity_date"},
        "products": {"selectable"},
        "deal_products": {"duration", "sum_no_discount", "discount_percentage"},
        "pipelines": {"selected"},
        "organization_fields": {"ui_visibility"},
        "deal_fields": {"index_visible_flag"},
        "users": {"signup_flow_variation"},
    }

    # Returned by the API only when requested, but the tap does not request them.
    # Fix: add to the stream's `additional_fields` (v2 include_fields).
    TAP_NOT_REQUESTING = {
        "deals": {"next_activity_date"},
        "organizations": {"next_activity_date"},
        "persons": {"next_activity_date"},
    }

    # Present in the API response but never populated by the test account
    NO_DATA_IN_ACCOUNT = {
        "files": {"email_message_id", "note_id"},
        "users": {"activated"},
        "products": {"unit_prices", "price"},
    }

    MISSING_FIELDS = _merge(STALE_SCHEMA_FIELDS, TAP_NOT_REQUESTING, NO_DATA_IN_ACCOUNT)

    @staticmethod
    def name():
        return "tap_tester_pipedrive_all_fields"

    def streams_to_test(self):
        return self.streams_with_data()

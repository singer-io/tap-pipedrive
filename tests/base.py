"""
Tap-specific configuration for the tap-tester base suite (tap_tester.base_suite_tests).

Each test module subclasses PipedriveBaseTest together with the relevant base suite test so
the generic assertions come for free; only name(), streams_to_test() and any tap-specific
hooks are defined per test.
"""
import os
from functools import lru_cache

import requests

from tap_tester.base_suite_tests.base_case import BaseCase


@lru_cache(maxsize=4)
def _validate_pipedrive_token(token):
    """Validate once per token without ever exposing it in an error message."""
    try:
        response = requests.get(
            'https://api.pipedrive.com/v1/users/me',
            params={'api_token': token},
            timeout=10,
        )
    except requests.RequestException as exc:
        raise AssertionError(
            "Pipedrive credential check could not reach /v1/users/me: {}. "
            "Verify network access and Pipedrive API availability."
            .format(type(exc).__name__)) from None

    if response.status_code == 401:
        raise AssertionError(
            "Pipedrive test credential was rejected (401 Unauthorized): "
            "TAP_PIPEDRIVE_API_TOKEN is invalid or expired. Refresh the token in Pipedrive "
            "and update the tap-tester/CI secret.")
    if response.status_code >= 400:
        raise AssertionError(
            "Pipedrive credential check failed with HTTP {} while calling /v1/users/me; "
            "verify the test account and Pipedrive API availability."
            .format(response.status_code))


class PipedriveBaseTest(BaseCase):
    """Setup expectations for test sub classes."""

    start_date = "2021-05-03T00:00:00Z"

    # Order in which PipedriveTap.streams syncs streams (see tap_pipedrive/tap.py)
    TAP_STREAM_ORDER = [
        'currency', 'activity_types', 'stages', 'filters', 'pipelines', 'notes',
        'users', 'activities', 'deals', 'files', 'organizations', 'organization_fields',
        'persons', 'products', 'product_variations', 'dealflow', 'deal_products',
        'deal_fields', 'deal_installments'
    ]

    # Streams the test account cannot sync. Discovery still lists them, but every sync-based
    # test must exclude them via syncable_streams().
    #   deal_installments: requires a Pipedrive Growth plan or above, 403 otherwise
    UNSUPPORTED_STREAMS = {'deal_installments'}

    # Streams with no records in the test account. Record-based assertions cannot be verified
    # for them until data is seeded, see spike/seed_pipedrive.md. Remove a stream once it has data.
    NO_DATA_STREAMS = {'notes', 'activities', 'files'}

    @staticmethod
    def tap_name():
        return "tap-pipedrive"

    @staticmethod
    def get_type():
        return "platform.pipedrive"

    def get_properties(self):
        return {'start_date': self.start_date}

    @staticmethod
    def get_credentials():
        token = os.getenv('TAP_PIPEDRIVE_API_TOKEN')
        if not token:
            raise AssertionError(
                "Pipedrive test credential is missing: TAP_PIPEDRIVE_API_TOKEN is not set. "
                "Set a current Pipedrive API token in the tap-tester environment.")
        _validate_pipedrive_token(token)
        return {'api_token': token}

    @classmethod
    def syncable_streams(cls):
        """Expected streams minus those the test account cannot sync (see UNSUPPORTED_STREAMS)"""
        return cls.expected_stream_names() - cls.UNSUPPORTED_STREAMS

    @classmethod
    def streams_with_data(cls):
        """Syncable streams that have records in the test account (see NO_DATA_STREAMS)"""
        return cls.syncable_streams() - cls.NO_DATA_STREAMS

    @classmethod
    def expected_metadata(cls):
        """The expected streams and metadata about the streams"""
        def incremental(replication_key='update_time'):
            return {
                cls.PRIMARY_KEYS: {'id'},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {replication_key},
                cls.RESPECTS_START_DATE: True,
                cls.API_LIMIT: 100,
            }

        def full_table(primary_key='id', **extra):
            return {
                cls.PRIMARY_KEYS: {primary_key},
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.RESPECTS_START_DATE: False,
                cls.API_LIMIT: 100,
                **extra,
            }

        return {
            'files': incremental(),
            'activities': incremental(),
            'activity_types': incremental(),
            'persons': incremental(),
            'pipelines': incremental(),
            'notes': incremental(),
            'stages': incremental(),
            'products': incremental(),
            'organizations': incremental(),
            'filters': incremental(),
            'deals': incremental(),
            'deal_fields': incremental(),
            'dealflow': incremental('log_time'),
            'users': incremental('modified'),
            'deal_products': full_table(),
            'currency': full_table(),
            'organization_fields': full_table(primary_key='field_code'),
            'product_variations': full_table(**{cls.PARENT_STREAM: 'products'}),
            'deal_installments': full_table(),
        }

import unittest
from unittest.mock import patch

import pytest

from tap_postgres import sync_logical_streams


class TestNewTableBookmarkSurvivesLogicalPhase(unittest.TestCase):
    """Regression test for MEL-605 / transferwise/pipelinewise-tap-postgres#107.

    When a new table is added to an already-running LOG_BASED pipeline, its
    initial full-table snapshot (the 'logical_initial' branch of
    sync_traditional_stream) bookmarks the end LSN before the snapshot runs.
    But sync_logical_streams then rebuilds state['bookmarks'] from scratch
    for the *pre-existing* pure-logical streams only: any LOG_BASED bookmark
    whose stream isn't in this call's `selected_streams` is dropped. The new
    table isn't part of that call (it was synced through the traditional
    path), so its freshly-set bookmark is silently discarded, and every
    subsequent run re-snapshots it from scratch instead of streaming
    incrementally. This bug is upstream and unpatched (the project is
    archived), hence xfail rather than a hard failure.
    """

    @pytest.mark.xfail(
        reason="known unpatched upstream bug: transferwise/pipelinewise-tap-postgres#107 (MEL-605)",
        strict=True,
    )
    @patch('tap_postgres.logical_replication.sync_tables')
    def test_new_table_bookmark_dropped_by_logical_phase(self, mock_sync_tables):
        mock_sync_tables.side_effect = lambda conn_config, streams, state, end_lsn, state_file: state

        conn_config = {'debug_lsn': False}
        pre_existing_stream = {
            'tap_stream_id': 'public-events',
            'table_name': 'events',
            'schema': {'properties': {}},
            'metadata': [
                {'breadcrumb': [], 'metadata': {'schema-name': 'public', 'database-name': 'foo_db'}}
            ],
        }
        state = {
            'currently_syncing': None,
            'bookmarks': {
                # pre-existing pure-logical stream, already streaming
                'public-events': {'lsn': 5000, 'version': 1, 'last_replication_method': 'LOG_BASED'},
                # table just added mid-run: its initial snapshot completed
                # and set its lsn bookmark via sync_traditional_stream's
                # 'logical_initial' branch, before sync_logical_streams runs
                # for the pre-existing streams
                'public-orders': {
                    'lsn': 99999,
                    'xmin': None,
                    'version': 2,
                    'last_replication_method': 'LOG_BASED',
                },
            },
        }

        state = sync_logical_streams(conn_config, [pre_existing_stream], state, 99999, None)

        # This is what breaks: the new table's bookmark should survive the
        # logical phase for the *other* streams, but sync_logical_streams
        # rebuilds state['bookmarks'] scoped only to the streams it was
        # handed and drops it.
        self.assertIn('public-orders', state['bookmarks'])

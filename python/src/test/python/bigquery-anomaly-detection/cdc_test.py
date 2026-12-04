#
# Copyright (C) 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.
#

"""Unit tests for bqmonitor.cdc."""

import unittest
from unittest import mock

import apache_beam as beam
from apache_beam.io.gcp.internal.clients import bigquery
from apache_beam.io.watermark_estimators import ManualWatermarkEstimator
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.utils.timestamp import Timestamp
from apitools.base.py.exceptions import HttpError
from parameterized import parameterized

from bqmonitor import cdc

_KMS_KEY = 'projects/p/locations/us/keyRings/r/cryptoKeys/k'
_TEMP_TABLE_KEY = 'p.tmp_ds.beam_ch_temp_abc'


class BuildChangesQueryTest(unittest.TestCase):
  def test_rejects_backtick_in_table(self):
    with self.assertRaisesRegex(ValueError, 'backtick'):
      cdc.build_changes_query(
          'p:d.t` x', Timestamp(0), Timestamp(60), 'APPENDS')


class ExecuteQueryEncryptionTest(unittest.TestCase):
  _SOURCE_KEY = 'projects/p/locations/us/keyRings/r/cryptoKeys/source'

  def _run(self, source_key=None, **transform_kwargs):
    """Runs the transform's query DoFn; returns dataset and query configs.

    The temp dataset is missing, and the source table has source_key.
    """
    query_fns = []

    def make_query_fn(*args, **kwargs):
      query_fns.append(real_query_fn(*args, **kwargs))
      return query_fns[-1]

    real_query_fn = cdc._ExecuteQueryFn
    with mock.patch.object(cdc, '_ExecuteQueryFn', side_effect=make_query_fn):
      _ = TestPipeline() | cdc.ReadBigQueryChangeHistory(
          table='my-proj:my_ds.my_table', project='p', **transform_kwargs)
    fn = query_fns[0]
    source = bigquery.Table(location='US')
    if source_key:
      source.encryptionConfiguration = bigquery.EncryptionConfiguration(
          kmsKeyName=source_key)
    with mock.patch.object(cdc.bigquery_tools, 'BigQueryWrapper') as wrapper:
      bq = wrapper.return_value
      bq.get_table.return_value = source
      bq.get_table_location.return_value = 'US'
      bq.client.datasets.Get.side_effect = HttpError({'status': 404}, '', '')
      fn.setup()
      list(fn.process(cdc._QueryRange(Timestamp(0), Timestamp(60))))
    self._bq = bq
    dataset = bq.client.datasets.Insert.call_args[0][0].dataset
    query = bq._start_job.call_args[0][0].job.configuration.query
    return dataset, query

  def _assert_key(self, dataset, query, key):
    expected = bigquery.EncryptionConfiguration(kmsKeyName=key) if key else None
    self.assertEqual(dataset.defaultEncryptionConfiguration, expected)
    self.assertEqual(query.destinationEncryptionConfiguration, expected)

  def test_kms_key_applied_to_temp_dataset_and_query(self):
    self._assert_key(*self._run(kms_key=_KMS_KEY, location='EU'), _KMS_KEY)
    self._bq.get_table.assert_not_called()

  def test_source_kms_key_used_for_auto_temp_dataset(self):
    self._assert_key(*self._run(source_key=self._SOURCE_KEY), self._SOURCE_KEY)

  def test_explicit_kms_key_wins_over_source_key(self):
    # Regression guard.
    self._assert_key(
        *self._run(source_key=self._SOURCE_KEY, kms_key=_KMS_KEY), _KMS_KEY)

  def test_user_temp_dataset_does_not_use_source_key(self):
    # Regression guard: the user's dataset default key applies instead.
    self._assert_key(
        *self._run(source_key=self._SOURCE_KEY, temp_dataset='user_ds'), None)

  def test_no_kms_key_leaves_default_encryption(self):
    # Regression guard: default behavior is unchanged without any key.
    self._assert_key(*self._run(), None)


class TempDatasetCreationTest(unittest.TestCase):
  def _setup_with_insert_error(self, status):
    fn = cdc._ExecuteQueryFn(
        table='p:d.t',
        project='p',
        change_function='APPENDS',
        temp_dataset='tmp_ds',
        location='US')
    with mock.patch.object(cdc.bigquery_tools, 'BigQueryWrapper') as wrapper:
      datasets = wrapper.return_value.client.datasets
      datasets.Get.side_effect = HttpError({'status': 404}, '', '')
      datasets.Insert.side_effect = HttpError({'status': status}, '', '')
      fn.setup()
    return datasets

  def test_concurrent_creation_conflict_is_ignored(self):
    datasets = self._setup_with_insert_error(409)
    datasets.Insert.assert_called_once()

  def test_other_insert_errors_are_raised(self):
    # Regression guard: non-conflict errors still fail setup().
    with self.assertRaises(HttpError):
      self._setup_with_insert_error(500)


class CleanupTempTablesTest(unittest.TestCase):
  _TOTAL_STREAMS = 4

  def _cleanup_signals(self, split_starts, emit_raw_batches):
    """Runs the Read SDF once per split [i, i+1) and returns cleanup signals."""
    sdf = cdc._ReadStorageStreamsSDF(emit_raw_batches=emit_raw_batches)
    element = cdc._QueryResult(
        temp_table_ref=bigquery.TableReference(
            projectId='p', datasetId='tmp_ds', tableId='beam_ch_temp_abc'),
        range_start=Timestamp(0),
        range_end=Timestamp(60))
    names = tuple(f'stream{i}' for i in range(self._TOTAL_STREAMS))
    signals = []
    with mock.patch.object(cdc.bq_storage, 'BigQueryReadClient'), \
        mock.patch.object(sdf, '_read_stream', return_value=[]), \
        mock.patch.object(sdf, '_read_stream_raw', return_value=[]):
      for i in split_starts:
        tracker = cdc._StreamRestrictionTracker(
            cdc._StreamRestriction(names, i, i + 1))
        for out in sdf.process(
            element, tracker, ManualWatermarkEstimator(Timestamp(0))):
          if isinstance(out, beam.pvalue.TaggedOutput):
            signals.append(out.value)
    return signals

  def _deleted_tables(self, signals):
    with mock.patch.object(cdc.bigquery_tools, 'BigQueryWrapper') as wrapper:
      with TestPipeline() as p:
        _ = (
            p
            | beam.Create(signals)
            | beam.ParDo(cdc._CleanupTempTablesFn()))
    return wrapper.return_value._delete_table.call_args_list

  @parameterized.expand([('rows', False), ('raw_batches', True)])
  def test_duplicate_signal_does_not_delete_table_early(self, _, emit_raw):
    # Split 0 is delivered twice; stream 3 has not been read yet.
    signals = self._cleanup_signals([0, 0, 1, 2], emit_raw)
    self.assertEqual(self._deleted_tables(signals), [])

  def test_deletes_once_after_all_streams_read(self):
    # Regression guard: all streams read (plus a duplicate) deletes once.
    signals = self._cleanup_signals([0, 1, 1, 2, 3], emit_raw_batches=False)
    self.assertEqual(
        self._deleted_tables(signals),
        [mock.call(*_TEMP_TABLE_KEY.split('.'))])


if __name__ == '__main__':
  unittest.main()

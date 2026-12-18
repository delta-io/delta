/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.kernel.acceptance.defaultengine;

import io.delta.kernel.acceptance.ReadSpec;
import io.delta.kernel.acceptance.SkippedTestList;
import io.delta.kernel.acceptance.Spec;

import java.util.List;
import java.util.Map;

/**
 * DefaultEngine-specific DAT skip list.
 *
 * <p>Every spec carrying a predicate is skipped, as predicate parsing is not supported at this
 * moment.
 *
 * <p>{@link #expectedFailures()} records the known divergences of the JNR backend against the
 * DAT v0.0.4 corpus, grouped by root cause. They still run: a spec that starts passing is reported
 * as an error, so a fix cannot land unnoticed. The {@code time(n)} group fails while the spec is
 * being deserialized rather than while the workload runs.
 */
public final class DefaultEngineSkipList extends SkippedTestList {

  private static final String TIME_PARSE =
      "The acceptance deserializer cannot parse time(n) in the spec's expected metadata "
          + "schemaString, so the spec fails before the workload runs";

  @Override
  protected List<String> parseTimeFailureReasons() {
    return List.of(TIME_PARSE);
  }

  @Override
  protected String skipBySpec(Spec spec) {
    // Skips specs with predicates since we don't support proper filtering of them yet.
    if (spec instanceof ReadSpec read
        && !(read.predicate() == null || read.predicate().isBlank())) {
      return "predicate workloads are out of scope: " + read.predicate();
    }
    return null;
  }

  @Override
  protected List<Map.Entry<String, List<String>>> expectedFailures() {
    return List.of(
        Map.entry(
            "Timestamp time travel is not supported: buildSnapshot rejects a spec that " +
            "carries a timestamp, because SnapshotBuilder exposes only atVersion",
            List.of(
                "ict_basic_read_v0_ts.json",
                "ict_dml_read_v0_ts.json",
                "ict_enable_later_read_v0_no_ict_ts.json",
                "ict_enable_later_read_v1_no_ict_ts.json",
                "ict_enable_later_read_v3_with_ict_ts.json",
                "ict_enabled_mid_lifecycle_read_v0_no_ict_ts.json",
                "ict_enabled_mid_lifecycle_read_v1_no_ict_ts.json",
                "ict_from_crc_read_v0_ts.json",
                "ict_from_crc_read_v1_ts.json",
                "ict_multiple_commits_read_v0_ts.json",
                "ict_multiple_commits_read_v1_ts.json",
                "ict_multiple_commits_read_v2_ts.json",
                "ict_time_travel_read_v0_ts.json",
                "ict_time_travel_read_v1_ts.json",
                "ict_time_travel_read_v2_ts.json",
                "ict_timestamp_resolution_edges_read_ts_v2_exact.json",
                "ict_timestamp_resolution_edges_read_ts_v2_minus_1ms.json",
                "ict_timestamp_resolution_edges_read_ts_v2_plus_1ms.json",
                "ict_timestamp_resolution_edges_read_ts_v3_exact.json",
                "ict_timestamp_resolution_edges_read_ts_v3_minus_1ms.json",
                "ict_with_checkpoint_read_v1_ts.json",
                "ict_with_checkpoint_read_v3_ts.json",
                "tt_at_syntax_timestamp_v0.json",
                "tt_at_syntax_timestamp_v1.json",
                "tt_column_defaults_timestamp_v0_empty.json",
                "tt_column_defaults_timestamp_v1_null.json",
                "tt_exact_timestamp_version_0_exact_ts.json",
                "tt_exact_timestamp_version_1_exact_ts.json",
                "tt_multi_version_scans_timestamp_v0.json",
                "tt_multi_version_scans_timestamp_v1.json",
                "tt_partition_evolution_timestamp_v0_old_partition.json",
                "tt_partition_evolution_timestamp_v1_new_partition.json",
                "tt_relation_caching_timestamp_v0.json",
                "tt_relation_caching_timestamp_v1.json",
                "tt_schema_evolution_timestamp_v0_old_schema.json",
                "tt_schema_evolution_timestamp_v1_new_schema.json",
                "tt_sql_syntax_timestamp_v0.json",
                "tt_sql_syntax_timestamp_v1.json",
                "tt_timestamp_between_commits_timestamp_v0.json",
                "tt_timestamp_between_commits_timestamp_v1.json",
                "tt_timestamp_between_commits_timestamp_v2.json",
                "tt_version_read_timestamp_v0.json",
                "tt_version_read_timestamp_v1.json",
                "tt_version_read_timestamp_v2.json")),
        Map.entry(
            TIME_PARSE,
            List.of(
                "ds_multi_file_time_snapshot.json")),
        Map.entry(
            "Error spec did not fail: the read path accepts input DAT expects it to reject",
            List.of(
                "cm_err_003_invalid_mode_error.json",
                "cp_checkpoint_only_table_error.json",
                "cp_err_missing_protocol_error.json",
                "ct_duplicate_metadata_error.json",
                "ct_duplicate_protocol_error.json",
                "ct_invalid_json_error.json",
                "ct_missing_data_file_error.json",
                "dsReadCorruptCheckpoint_error.json",
                "dsReadCorruptJson_error.json",
                "dsReadModifyCheckpoint_error.json",
                "dv_err_001_checksum_error.json",
                "dv_err_002_missing_file_error.json",
                "dv_err_003_malformed_path_error.json",
                "err_add_and_remove_same_path_dv_error.json",
                "err_duplicate_add_same_version_error.json",
                "err_dv_invalid_storage_type_error.json",
                "err_schema_empty_error.json",
                "err_schema_invalid_json_error.json",
                "tt_after_vacuum_error.json")),
        Map.entry(
            "Unrecognized table features render as the literal \"unknown\": the FFI protocol " +
            "visitor calls TableFeature::Unknown(String).as_ref(), which returns the variant " +
            "name and not the payload, so every unknown feature dedupes into one entry",
            List.of(
                "pv_002_upgrade_to_current_snapshot.json",
                "pv_002_upgrade_to_current_snapshot_v2.json",
                "pv_unknown_writer_feature_ok_snapshot.json")),
        Map.entry(
            "The _metadata.file_path pseudo-column is not projectable",
            List.of(
                "DV-003_metadata_file_path.json")),
        Map.entry(
            "Table feature 'redirectReaderWriter-preview' is not supported",
            List.of(
                "pv_002_upgrade_to_current_read_latest.json")));
  }
}

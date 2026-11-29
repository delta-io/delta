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

package org.apache.spark.sql.delta.catalog

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.delta.DeltaOptions
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest

/**
 * Unit tests for [[AbstractDeltaCatalog.mergeStagedWriteOptions]]. These cover the
 * `StagedDeltaTableV2.commitStagedChanges` merge of caller `writeOptions` with catalog
 * `sqlWriteOptions` and do not require a Unity Catalog server or cloud bucket.
 */
class AbstractDeltaCatalogStagedWriteOptionsSuite
    extends QueryTest
    with DeltaSQLCommandTest {

  private val overwriteMarker = DeltaOptions.IS_DATAFRAME_WRITER_V1_SAVE_AS_TABLE_OVERWRITE
  private val fsAccessKey = "fs.s3a.access.key"
  private val fsSecretKey = "fs.s3a.secret.key"

  test("empty writeOptions keeps catalog sqlWriteOptions") {
    val sqlWriteOptions = Map(fsAccessKey -> "vended-key")
    val merged = AbstractDeltaCatalog.mergeStagedWriteOptions(Map.empty, sqlWriteOptions)
    assert(merged === sqlWriteOptions)
  }

  test("empty sqlWriteOptions keeps caller writeOptions") {
    val writeOptions = Map(overwriteMarker -> "true")
    val merged = AbstractDeltaCatalog.mergeStagedWriteOptions(writeOptions, Map.empty)
    assert(merged === writeOptions)
  }

  test("V1 overwrite marker is kept together with UC fs.* options") {
    val writeOptions = Map(overwriteMarker -> "true")
    val sqlWriteOptions = Map(
      fsAccessKey -> "vended-key",
      fsSecretKey -> "vended-secret")
    val merged = AbstractDeltaCatalog.mergeStagedWriteOptions(writeOptions, sqlWriteOptions)
    assert(merged(overwriteMarker) === "true")
    assert(merged(fsAccessKey) === "vended-key")
    assert(merged(fsSecretKey) === "vended-secret")
  }

  test("caller writeOptions override the same keys from sqlWriteOptions") {
    val writeOptions = Map(
      overwriteMarker -> "true",
      fsAccessKey -> "caller-key")
    val sqlWriteOptions = Map(
      fsAccessKey -> "vended-key",
      fsSecretKey -> "vended-secret")
    val merged = AbstractDeltaCatalog.mergeStagedWriteOptions(writeOptions, sqlWriteOptions)
    assert(merged(overwriteMarker) === "true")
    assert(merged(fsAccessKey) === "caller-key")
    assert(merged(fsSecretKey) === "vended-secret")
  }
}

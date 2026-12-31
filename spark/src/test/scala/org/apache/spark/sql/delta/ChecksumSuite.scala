/*
 * Copyright (2021) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta

import java.io.File
import java.util.TimeZone

import com.databricks.spark.util.{Log4jUsageLogger, UsageRecord}
import org.apache.spark.sql.delta.DeltaTestUtils._
import org.apache.spark.sql.delta.actions.{DeletionVectorDescriptor, DomainMetadata, LastManifestCommit, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.delta.coordinatedcommits.CatalogManagedTestBaseSuite
import org.apache.spark.sql.delta.hooks.ChecksumHook
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DeletedRecordCountsHistogramUtils
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DeltaSQLTestUtils}
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}

import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.test.SharedSparkSession

class ChecksumSuite
  extends QueryTest
  with SharedSparkSession
  with DeltaTestUtilsBase
  with DeltaSQLCommandTest
  with DeltaSQLTestUtils
  with DeltaTableProvider
  with CatalogManagedTestBaseSuite {

  override def sparkConf: SparkConf = super.sparkConf
    .set(DeltaSQLConf.INCREMENTAL_COMMIT_FORCE_VERIFY_IN_TESTS, false)

  test(s"A Checksum should be written after every commit when " +
    s"${DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key} is true") {
    def testChecksumFile(writeChecksumEnabled: Boolean): Unit = {
      // Set up the log by explicitly creating the table otherwise we can't
      // construct the DeltaLog via the table name.
      withTempTable(createTable = true) { tableName =>
        withSQLConf(
          DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> writeChecksumEnabled.toString) {
          def checksumExists(deltaLog: DeltaLog, version: Long): Boolean = {
            val checksumFile = new File(FileNames.checksumFile(deltaLog.logPath, version).toUri)
            checksumFile.exists()
          }

          // Commit the txn
          val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
          val txn = log.startTransaction(log.initialCatalogTable)
          val txnCommitVersion = txn.commit(Seq.empty, DeltaOperations.Truncate())
          assert(checksumExists(log, txnCommitVersion) == writeChecksumEnabled)
        }
      }
    }

    testChecksumFile(writeChecksumEnabled = true)
    testChecksumFile(writeChecksumEnabled = false)
  }

  private def setTimeZone(timeZone: String): Unit = {
    spark.sql(s"SET spark.sql.session.timeZone = $timeZone")
    TimeZone.setDefault(TimeZone.getTimeZone(timeZone))
  }

  test("Incremental checksums: post commit snapshot should have a checksum " +
      "without triggering state reconstruction") {
    for (incrementalCommitEnabled <- BOOLEAN_DOMAIN) {
      withSQLConf(
        DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "false",
        DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> incrementalCommitEnabled.toString,
        DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_FORCE_VERIFICATION_MODE_FOR_NON_UTC_ENABLED.key ->
          "false"
      ) {
        withTempTable(createTable = false) { tableName =>
          // Set the timezone to UTC to avoid triggering force verification of all files in CRC
          // for non utc environments.
          setTimeZone("UTC")
          val df = spark.range(1)
          df.write.format("delta").mode("append").saveAsTable(tableName)
          val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
          log
            .startTransaction()
            .commit(Seq(createTestAddFile()), DeltaOperations.Write(SaveMode.Append))
          val postCommitSnapshot = log.snapshot
          assert(postCommitSnapshot.version == 1)
          assert(!postCommitSnapshot.stateReconstructionTriggered)
          assert(postCommitSnapshot.checksumOpt.isDefined == incrementalCommitEnabled)

          postCommitSnapshot.checksumOpt.foreach { incrementalChecksum =>
            val checksumFromStateReconstruction = postCommitSnapshot.computeChecksum
            assert(incrementalChecksum.copy(txnId = None) == checksumFromStateReconstruction)
          }
        }
      }
    }
  }

  def testIncrementalChecksumWrites(tableMutationOperation: String => Unit): Unit = {
    withTempTable(createTable = false) { tableName =>
      withSQLConf(
        DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
        DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key ->"true") {
        val df = spark.range(10).withColumn("id2", col("id") % 2)
        df.write
          .format("delta")
          .partitionBy("id")
          .mode("append")
          .saveAsTable(tableName)

        tableMutationOperation(tableName)
        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val checksumOpt = log.snapshot.checksumOpt
        assert(checksumOpt.isDefined)
        val checksum = checksumOpt.get
        val computedChecksum = log.snapshot.computeChecksum
        assert(checksum.copy(txnId = None) === computedChecksum)
      }
    }
  }

  test("Incremental checksums: INSERT") {
    testIncrementalChecksumWrites { tableName =>
      sql(s"INSERT INTO $tableName SELECT *, 1 FROM range(10, 20)")
    }
  }

  test("Incremental checksums: UPDATE") {
    testIncrementalChecksumWrites { tableName =>
      sql(s"UPDATE $tableName SET id2 = id + 1 WHERE id % 2 = 0")
    }
  }

  test("Incremental checksums: DELETE") {
    testIncrementalChecksumWrites { tableName =>
      sql(s"DELETE FROM $tableName WHERE id % 2 = 0")
    }
  }

  test("Checksum validation should happen on checkpoint") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      // Disabled for this test because with it enabled, a corrupted Protocol
      // or Metadata will trigger a failure earlier than the full validation.
      DeltaSQLConf.USE_PROTOCOL_AND_METADATA_FROM_CHECKSUM_ENABLED.key -> "false"
    ) {
      withTempTable(createTable = false) { tableName =>
        spark
          .range(10)
          .write
          .format("delta")
          .saveAsTable(tableName)
        spark.range(1)
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(tableName)
        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val checksumOpt = log.readChecksum(1)
        assert(checksumOpt.isDefined)
        val checksum = checksumOpt.get
        // Corrupt the checksum file.
        val corruptedChecksum = checksum.copy(
          protocol =
            checksum.protocol.copy(minReaderVersion = checksum.protocol.minReaderVersion + 1),
          metadata = checksum.metadata.copy(description = "corrupted"),
          numProtocol = 2,
          numMetadata = 2,
          tableSizeBytes = checksum.tableSizeBytes + 1,
          numFiles = checksum.numFiles + 1)
        val corruptedChecksumJson = JsonUtils.toJson(corruptedChecksum)
        log.store.write(
          FileNames.checksumFile(log.logPath, 1),
          Seq(corruptedChecksumJson).toIterator,
          overwrite = true)
        DeltaLog.clearCache()
        val log2 = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val usageLogs = Log4jUsageLogger.track {
          intercept[DeltaIllegalStateException] {
            log2.checkpoint()
          }
        }
        val validationFailureLogs = filterUsageRecords(usageLogs, "delta.checksum.invalid")
        assert(validationFailureLogs.size == 1)
        validationFailureLogs.foreach { log =>
          val usageLogBlob = JsonUtils.fromJson[Map[String, Any]](log.blob)
          val mismatchingFieldsOpt = usageLogBlob.get("mismatchingFields")
          assert(mismatchingFieldsOpt.isDefined)
          val mismatchingFieldsSet = mismatchingFieldsOpt.get.asInstanceOf[Seq[String]].toSet
          val expectedMismatchingFields = Set(
            "protocol",
            "metadata",
            "numOfProtocol",
            "numOfMetadata",
            "tableSizeBytes",
            "numFiles"
          )
          assert(mismatchingFieldsSet === expectedMismatchingFields)
        }
      }
    }
  }

  test("incremental commit verify mode should always detect invalid .crc") {
    withSQLConf(
      DeltaSQLConf.INCREMENTAL_COMMIT_VERIFY.key -> "true",
      DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "false",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_ENABLED.key -> "false",
      DeltaSQLConf.USE_PROTOCOL_AND_METADATA_FROM_CHECKSUM_ENABLED.key -> "true"
    ) {
      // Explicitly create the table w/o any AddFile for the subsequent
      // DeltaLog construction.
      withTempTable(createTable = true) { tableName =>
        import deltaImplicits._
        val numAddFiles = 10

        // Procedure:
        // 1. Populate the table with several files
        // 2. Start a new transaction
        // 3. Intentionally try to commit the same files again
        //    a. Silently duplicated AddFile breaks incremental commit invariants
        //    b. Incrementally computed .crc is thus invalid
        //    c. Incremental commit verification should detect the "invalid" .crc
        //    d. Post-commit snapshot should have empty checksumOpt
        // 4. Clear the delta log cache so we pick up the correct (fallback) .crc
        // 5. Create a new snapshot and manually validate the .crc

        val files = (1 to numAddFiles).map(i => createTestAddFile(encodedPath = i.toString))
        DeltaLog
          .forTable(spark, TableIdentifier(tableName))
          .startTransaction()
          .commitWriteAppend(files: _*)

        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val txn = log.startTransaction()
        val expected =
          s"""
             |FileSizeHistogram mismatch in file sizes
             |FileSizeHistogram mismatch in file counts
             |Table size (bytes) - Expected: ${2*numAddFiles} Computed: $numAddFiles
             |Number of files - Expected: ${2*numAddFiles} Computed: $numAddFiles
          """.stripMargin.trim

        val Seq(corruptionReport) = collectUsageLogs("delta.checksum.invalid") {
          // Intentionally re-add the same files, without identifying them as duplicates
          txn.commitWriteAppend(files: _*)
        }
        val error = JsonUtils.fromJson[Map[String, Any]](corruptionReport.blob).get("error")
        assert(error.exists(_.asInstanceOf[String].contains(expected)))
        assert(log.snapshot.checksumOpt.isEmpty)
      }
    }
  }

  test("force checksum validation due to stale checkpoint") {
    withSQLConf(
      DeltaSQLConf.INCREMENTAL_COMMIT_VERIFY.key -> "false",
      // Set this to 0 to ensure that validation is not
      // skipped due the checkpoint not being old enough
      DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_MIN_TIME_INTERVAL_MINUTES.key -> "0",
      DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_ENABLED.key -> "false",
      DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_INTERVAL.key -> "999"
    ) {
      withTempTable(createTable = false) { tableName =>
        spark
          .range(4)
          .write
          .format("delta")
          .saveAsTable(tableName)
        // Create checkpoint at version 0
        DeltaLog.forTable(spark, TableIdentifier(tableName)).checkpoint()
        def validateAttemptedTransactionFails: Unit = {
          DeltaLog.clearCache()
          val usageLogs = Log4jUsageLogger.track {
            intercept[DeltaIllegalStateException] {
              DeltaLog
              .forTable(spark, TableIdentifier(tableName))
              .startTransaction()
            }
          }
          val validationFailureLogs = filterUsageRecords(usageLogs, "delta.checksum.invalid")
          assert(validationFailureLogs.size == 1)
          validationFailureLogs.foreach { log =>
            val usageLogBlob = JsonUtils.fromJson[Map[String, Any]](log.blob)
            val mismatchingFieldsOpt = usageLogBlob.get("mismatchingFields")
            assert(mismatchingFieldsOpt.isDefined)
            val mismatchingFieldsSet = mismatchingFieldsOpt.get.asInstanceOf[Seq[String]].toSet
            val expectedMismatchingFields = Set(
              "numOfProtocol",
              "numOfMetadata",
              "tableSizeBytes",
              "numFiles"
            )
            assert(mismatchingFieldsSet === expectedMismatchingFields)
          }
        }
        // Write 4 commits. Also, corrupt every checksum file.
        (1 to 4).foreach { version =>
          spark.range(1)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(tableName)
          // Corrupt the checksum file.
          val log = DeltaLog
            .forTable(spark, TableIdentifier(tableName))
          val checksum = log.readChecksum(version).get
          val corruptedChecksum = checksum.copy(
            numProtocol = 2,
            numMetadata = 2,
            tableSizeBytes = checksum.tableSizeBytes + 1,
            numFiles = checksum.numFiles + 1)
          val corruptedChecksumJson = JsonUtils.toJson(corruptedChecksum)
          log.store.write(
            FileNames.checksumFile(log.logPath, version),
            Seq(corruptedChecksumJson).toIterator,
            overwrite = true)

          withSQLConf(
            // Set the forced checksum validation interval to the current version
            // so that validation is triggered
            DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_INTERVAL.key -> version.toString
          ) {
            validateAttemptedTransactionFails
          }
          withSQLConf(
            // Set the validation interval to a value smaller than the current version
            // so that validation is triggered
            DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_INTERVAL.key -> "0"
          ) {
            validateAttemptedTransactionFails
          }
          withSQLConf(
            DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_INTERVAL.key -> "0",
            // Validation should only be triggered if the checkpoint was
            // created more than 999 minutes ago. Which should not be
            // the case here.
            DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_MIN_TIME_INTERVAL_MINUTES.key -> "999"
          ) {
            DeltaLog.clearCache()
            DeltaLog
              .forTable(spark, TableIdentifier(tableName))
              .startTransaction()
          }
        }
      }
    }
  }

  test("VersionChecksum round-trips lastManifestCommit and omits it when None") {
    val lmc = LastManifestCommit(contentRootVersion = 41, version = 43)
    val base = VersionChecksum(
      txnId = None,
      tableSizeBytes = 100,
      numFiles = 1,
      numDeletedRecordsOpt = None,
      numDeletionVectorsOpt = None,
      numMetadata = 1,
      numProtocol = 1,
      inCommitTimestampOpt = None,
      setTransactions = None,
      domainMetadata = None,
      metadata = Metadata(),
      protocol = Protocol(),
      fileSizeHistogram = None,
      deletedRecordCountsHistogramOpt = None,
      allFiles = None,
      lastManifestCommit = Some(lmc))

    val json = JsonUtils.toJson(base)
    assert(JsonUtils.fromJson[VersionChecksum](json).lastManifestCommit.contains(lmc))

    // None serializes as absent (mapper uses Include.NON_ABSENT), so existing CRCs stay unchanged.
    val jsonWithoutLmc = JsonUtils.toJson(base.copy(lastManifestCommit = None))
    assert(!jsonWithoutLmc.contains("lastManifestCommit"))
    // A CRC written before this field existed deserializes to None.
    assert(JsonUtils.fromJson[VersionChecksum](jsonWithoutLmc).lastManifestCommit.isEmpty)
  }

  /** Loads a fresh snapshot of `tableName`, bypassing any cached DeltaLog/Snapshot. */
  private def freshSnapshot(tableName: String): Snapshot = {
    DeltaLog.clearCache()
    DeltaLog.forTable(spark, TableIdentifier(tableName)).update()
  }

  private def withCrcTable(f: String => Unit): Unit = {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      DeltaSQLConf.DELTA_WRITE_SET_TRANSACTIONS_IN_CRC.key -> "true"
    ) {
      withTempTable(createTable = false)(f)
    }
  }

  test("Snapshot state fields are served from the CRC without state reconstruction") {
    withCrcTable { tableName =>
      spark.range(10).withColumn("id2", col("id") % 2)
        .write.format("delta").partitionBy("id").saveAsTable(tableName)
      sql(s"INSERT INTO $tableName SELECT *, 1 FROM range(10, 20)")

      val s = freshSnapshot(tableName)
      val crc = s.checksumOpt.getOrElse(fail("test setup should have produced a CRC file"))

      // Fields the CRC carries are served from it, so no state reconstruction is triggered.
      assert(s.sizeInBytes == crc.tableSizeBytes)
      assert(s.numOfFiles == crc.numFiles)
      assert(s.numOfMetadata == crc.numMetadata)
      assert(s.numOfProtocol == crc.numProtocol)
      assert(s.setTransactions.toSet == crc.setTransactions.getOrElse(Nil).toSet)
      assert(s.numOfSetTransactions == crc.setTransactions.getOrElse(Nil).length)
      assert(s.domainMetadata.toSet == crc.domainMetadata.getOrElse(Nil).toSet)
      assert(!s.stateReconstructionTriggered,
        "fields available in the CRC must not trigger state reconstruction")

      // numOfRemoves is not tracked by the CRC and still needs the state reconstruction.
      assert(s.numOfRemoves == 0L)
      assert(s.stateReconstructionTriggered,
        "numOfRemoves should fall back to state reconstruction")
    }
  }

  test("disabling fastQueryPath.enabled bypasses the CRC-backed snapshot state") {
    withSQLConf(DeltaSQLConf.FAST_QUERY_PATH_ENABLED.key -> "false") {
      withCrcTable { tableName =>
        spark.range(10).write.format("delta").saveAsTable(tableName)
        val s = freshSnapshot(tableName)
        assert(s.checksumOpt.isDefined, "test setup should have produced a CRC file")
        // With the fast query path off, checksumOptForState is empty, so a CRC-backed field
        // falls back to a full state reconstruction instead of being served from the checksum.
        assert(s.sizeInBytes == s.checksumOpt.get.tableSizeBytes)
        assert(s.stateReconstructionTriggered,
          "disabling fastQueryPath.enabled must bypass the CRC and reconstruct state")
      }
    }
  }

  test("Snapshot state falls back per field when the CRC lacks setTransactions") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      // Produce a CRC that does not carry setTransactions.
      DeltaSQLConf.DELTA_WRITE_SET_TRANSACTIONS_IN_CRC.key -> "false"
    ) {
      withTempTable(createTable = false) { tableName =>
        spark.range(5).write.format("delta").saveAsTable(tableName)
        val s = freshSnapshot(tableName)
        assert(s.checksumOpt.isDefined)
        assert(s.checksumOpt.get.setTransactions.isEmpty,
          "test setup should produce a CRC without setTransactions")

        // Fields the CRC does carry are still served from it.
        assert(s.numOfFiles == s.checksumOpt.get.numFiles)
        assert(s.sizeInBytes == s.checksumOpt.get.tableSizeBytes)
        assert(!s.stateReconstructionTriggered,
          "a CRC missing one field must not disable the fast path for the other fields")

        // Only the missing field falls back.
        assert(s.setTransactions.isEmpty)
        assert(s.stateReconstructionTriggered,
          "setTransactions should fall back to state reconstruction")
      }
    }
  }

  test("setTransactions are dropped from the CRC once a retention period is configured") {
    withCrcTable { tableName =>
      spark.range(5).write.format("delta").saveAsTable(tableName)
      sql(s"ALTER TABLE $tableName SET TBLPROPERTIES " +
        s"('delta.setTransactionRetentionDuration' = '30 days')")

      val s = freshSnapshot(tableName)
      assert(s.minSetTransactionRetentionTimestamp.isDefined)

      // The write path stops recording setTransactions in the CRC as soon as a retention
      // period is configured, so a CRC can never hand out entries that state reconstruction
      // would have filtered out and no extra guard is needed when reading.
      assert(s.checksumOpt.get.setTransactions.isEmpty,
        "the CRC must not carry setTransactions once a retention period is configured")

      // Other fields are still served from the CRC.
      assert(s.numOfFiles == s.checksumOpt.get.numFiles)
      assert(!s.stateReconstructionTriggered)

      // setTransactions therefore falls back to state reconstruction.
      assert(s.setTransactions.isEmpty)
      assert(s.stateReconstructionTriggered,
        "setTransactions should fall back when the CRC does not carry them")
    }
  }

  for (writeChecksum <- BOOLEAN_DOMAIN)
  test(s"DV metrics remain available after disabling DV creation: writeChecksum=$writeChecksum") {
    withCrcTable { tableName =>
      withSQLConf(
        DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> writeChecksum.toString,
        DeltaSQLConf.DELTA_CHECKSUM_DV_METRICS_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_DELETED_RECORD_COUNTS_HISTOGRAM_ENABLED.key -> "true",
        DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true"
      ) {
        sql(s"CREATE TABLE $tableName (id LONG) USING delta " +
          s"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        spark.range(10).coalesce(1).write.format("delta").mode("append").saveAsTable(tableName)
        sql(s"DELETE FROM $tableName WHERE id = 1")
        val expectedHistogram = DeletedRecordCountsHistogramUtils.emptyHistogram
        expectedHistogram.insert(1L)

        for (dvCreationEnabled <- Seq(true, false)) {
          if (!dvCreationEnabled) {
            sql(s"ALTER TABLE $tableName SET TBLPROPERTIES " +
              s"('delta.enableDeletionVectors' = 'false')")
          }
          for (readFromChecksum <- BOOLEAN_DOMAIN) {
            withSQLConf(
              DeltaSQLConf.FAST_QUERY_PATH_ENABLED.key -> readFromChecksum.toString) {
              val snapshot = freshSnapshot(tableName)
              assert(snapshot.checksumOpt.isDefined == writeChecksum)
              snapshot.checksumOpt.foreach { checksum =>
                assert(checksum.numDeletedRecordsOpt.contains(1L))
                assert(checksum.numDeletionVectorsOpt.contains(1L))
                assert(checksum.deletedRecordCountsHistogramOpt.contains(expectedHistogram))
              }

              val metricsInChecksum = writeChecksum && readFromChecksum
              assert(snapshot.numDeletedRecordsOptIfKnown ==
                Option.when(metricsInChecksum)(Some(1L)))
              assert(snapshot.numDeletionVectorsOptIfKnown ==
                Option.when(metricsInChecksum)(Some(1L)))
              assert(snapshot.deletedRecordCountsHistogramOptIfKnown ==
                Option.when(metricsInChecksum)(Some(expectedHistogram)))
              assert(!snapshot.stateReconstructionTriggered,
                "IfKnown accessors must not trigger state reconstruction")

              // Existing DVs are still readable when creation is disabled. Both access paths
              // must report them, including their deleted-record histogram (delta-io/delta#7507).
              assert(snapshot.numDeletedRecordsOpt.contains(1L))
              assert(snapshot.numDeletionVectorsOpt.contains(1L))
              assert(snapshot.deletedRecordCountsHistogramOpt.contains(expectedHistogram))
              assert(snapshot.numDeletedRecordsOptIfKnown.contains(Some(1L)))
              assert(snapshot.numDeletionVectorsOptIfKnown.contains(Some(1L)))
              assert(snapshot.deletedRecordCountsHistogramOptIfKnown.contains(
                Some(expectedHistogram)))
              assert(snapshot.stateReconstructionTriggered == !metricsInChecksum,
                s"writeChecksum=$writeChecksum, readFromChecksum=$readFromChecksum, " +
                  s"dvCreationEnabled=$dvCreationEnabled")
              assert(snapshot.validateChecksum())
            }
          }
        }
      }
    }
  }

  for {
    metricsEnabled <- BOOLEAN_DOMAIN
    histogramEnabled <- BOOLEAN_DOMAIN
    if !metricsEnabled || !histogramEnabled
  }
  test(s"DV metrics respect collection configs: " +
      s"metricsEnabled=$metricsEnabled, histogramEnabled=$histogramEnabled") {
    withCrcTable { tableName =>
      withSQLConf(
        DeltaSQLConf.DELTA_CHECKSUM_DV_METRICS_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_DELETED_RECORD_COUNTS_HISTOGRAM_ENABLED.key -> "true",
        DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true"
      ) {
        sql(s"CREATE TABLE $tableName (id LONG) USING delta " +
          s"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        spark.range(10).coalesce(1).write.format("delta").mode("append").saveAsTable(tableName)
        sql(s"DELETE FROM $tableName WHERE id = 1")
        sql(s"ALTER TABLE $tableName SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")

        for (readFromChecksum <- BOOLEAN_DOMAIN) {
          withSQLConf(
            DeltaSQLConf.FAST_QUERY_PATH_ENABLED.key -> readFromChecksum.toString,
            DeltaSQLConf.DELTA_CHECKSUM_DV_METRICS_ENABLED.key -> metricsEnabled.toString,
            DeltaSQLConf.DELTA_DELETED_RECORD_COUNTS_HISTOGRAM_ENABLED.key ->
              histogramEnabled.toString
          ) {
            val snapshot = freshSnapshot(tableName)
            assert(snapshot.checksumOpt.flatMap(_.numDeletionVectorsOpt).contains(1L))
            assert(snapshot.checksumOpt.flatMap(_.deletedRecordCountsHistogramOpt).nonEmpty)
            assert(snapshot.deletedRecordCountsHistogramOpt.isEmpty)
            assert(!snapshot.stateReconstructionTriggered,
              "disabled histogram collection must not trigger state reconstruction")
            assert(snapshot.numDeletedRecordsOpt == Option.when(metricsEnabled)(1L))
            assert(snapshot.numDeletionVectorsOpt == Option.when(metricsEnabled)(1L))
            assert(snapshot.stateReconstructionTriggered == (metricsEnabled && !readFromChecksum))
          }
        }
      }
    }
  }

  test("validateChecksum still compares the CRC against state reconstruction") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "false"
    ) {
      withTempTable(createTable = false) { tableName =>
        spark.range(5).write.format("delta").saveAsTable(tableName)
        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val version = log.update().version
        val checksum = log.readChecksum(version).get
        // Corrupt only the aggregate fields, leaving protocol/metadata intact.
        log.store.write(
          FileNames.checksumFile(log.logPath, version),
          Iterator(JsonUtils.toJson(checksum.copy(
            tableSizeBytes = checksum.tableSizeBytes + 1,
            numFiles = checksum.numFiles + 1))),
          overwrite = true)

        val s = freshSnapshot(tableName)
        // Even though the accessors are now served from the (corrupted) CRC, validation must
        // still compare it against an independently computed state and detect the mismatch.
        assert(s.numOfFiles == checksum.numFiles + 1)
        val usageLogs = Log4jUsageLogger.track {
          assert(!s.validateChecksum(), "validation should have failed for a corrupted CRC")
        }
        val mismatches = filterUsageRecords(usageLogs, "delta.checksum.invalid")
        assert(mismatches.size == 1)
        val blob = JsonUtils.fromJson[Map[String, Any]](mismatches.head.blob)
        val fields = blob("mismatchingFields").asInstanceOf[Seq[String]].toSet
        assert(fields == Set("tableSizeBytes", "numFiles"))
      }
    }
  }

  private val negativeChecksumFieldOpType = "delta.checksum.compute.negativeField"

  private def withIncrementalCrcNoVerify(
      skipChecksumOnNegativeField: Boolean = true)(f: => Unit): Unit = {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "true",
      DeltaSQLConf.INCREMENTAL_COMMIT_VERIFY.key -> "false",
      DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "false",
      DeltaSQLConf.INCREMENTAL_COMMIT_SKIP_CHECKSUM_ON_NEGATIVE_FIELD.key ->
        skipChecksumOnNegativeField.toString
    )(f)
  }

  private def negativeFieldsFromUsageLog(blob: String): Map[String, Any] = {
    val parsedBlob = JsonUtils.fromJson[Map[String, Any]](blob)
    parsedBlob("negativeFields").asInstanceOf[Map[String, Any]]
  }

  test("incremental checksum with negative numFiles and tableSizeBytes is not written") {
    withIncrementalCrcNoVerify() {
      withTempTable(createTable = true) { tableName =>
        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        assert(log.update().numOfFiles == 0)
        // Removing a file that is not live drives the incremental counters below zero.
        val notLiveRemove = createTestAddFile(encodedPath = "notLive", size = 100L)
          .removeWithTimestamp()
        val usageLogs = Log4jUsageLogger.track {
          log.startTransaction().commit(Seq(notLiveRemove), DeltaOperations.Truncate())
        }
        val version = log.update().version

        val negativeFieldLogs = filterUsageRecords(usageLogs, negativeChecksumFieldOpType)
        assert(negativeFieldLogs.nonEmpty)
        val blob = JsonUtils.fromJson[Map[String, Any]](negativeFieldLogs.head.blob)
        assert(blob("attemptVersion").toString.toLong == version)
        assert(blob("skippedChecksumWrite") == true)
        val negativeFields = negativeFieldsFromUsageLog(negativeFieldLogs.head.blob)
        assert(negativeFields("numFiles").toString.toLong == -1L)
        assert(negativeFields("tableSizeBytes").toString.toLong == -100L)

        // The post-commit hook falls back to state reconstruction, so the CRC carries the true
        // (empty) state rather than the negative incremental one.
        val crc = log.readChecksum(version)
        assert(crc.isDefined)
        assert(crc.get.numFiles == 0L)
        assert(crc.get.tableSizeBytes == 0L)

        // The next incremental checksum builds on the reconstructed CRC, not the drifted one.
        val nextFile = createTestAddFile(encodedPath = "next", size = 7L)
        log.startTransaction().commit(Seq(nextFile), DeltaOperations.Write(SaveMode.Append))
        val nextCrc = log.readChecksum(log.update().version)
        assert(nextCrc.isDefined)
        assert(nextCrc.get.numFiles == 1L)
        assert(nextCrc.get.tableSizeBytes == 7L)
      }
    }
  }

  /** Derives the checksum for removing a non-live file from an empty table, tracking logs. */
  private def deriveChecksumForNotLiveRemove(
      tableName: String): (Either[String, VersionChecksum], Seq[UsageRecord]) = {
    val testDeltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
    val oldVersion = testDeltaLog.update().version
    val oldCrc = testDeltaLog.readChecksum(oldVersion)
    assert(oldCrc.exists(_.numFiles == 0L))
    val notLiveRemove = createTestAddFile(encodedPath = "notLive", size = 100L)
      .removeWithTimestamp()
    val testSpark = spark
    var result: Either[String, VersionChecksum] = null
    val usageLogs = Log4jUsageLogger.track {
      result = new RecordChecksum {
        override val deltaLog: DeltaLog = testDeltaLog
        override protected def spark: SparkSession = testSpark
      }.incrementallyDeriveChecksum(
        testSpark,
        testDeltaLog,
        versionToCompute = oldVersion + 1,
        actions = Seq(notLiveRemove),
        metadataOpt = None,
        protocolOpt = None,
        operationName = DeltaOperations.Truncate().name,
        txnIdOpt = None,
        previousVersionState = Right(oldCrc.get),
        mustIncludeFileSizeHistogram = false,
        includeAddFilesInCrc = false)
    }
    (result, filterUsageRecords(usageLogs, negativeChecksumFieldOpType))
  }

  test("incrementallyDeriveChecksum returns NEGATIVE_CHECKSUM_FIELD for negative fields") {
    withIncrementalCrcNoVerify() {
      withTempTable(createTable = true) { tableName =>
        val (result, negativeFieldLogs) = deriveChecksumForNotLiveRemove(tableName)
        assert(result == Left("NEGATIVE_CHECKSUM_FIELD"))
        assert(negativeFieldLogs.size == 1)
        val blob = JsonUtils.fromJson[Map[String, Any]](negativeFieldLogs.head.blob)
        assert(blob("skippedChecksumWrite") == true)
      }
    }
  }

  test("negative incremental checksum is only logged when skipping the write is disabled") {
    withIncrementalCrcNoVerify(skipChecksumOnNegativeField = false) {
      withTempTable(createTable = true) { tableName =>
        val (result, negativeFieldLogs) = deriveChecksumForNotLiveRemove(tableName)
        assert(result.isRight)
        assert(result.toOption.get.numFiles == -1L)
        assert(result.toOption.get.tableSizeBytes == -100L)
        assert(negativeFieldLogs.size == 1)
        val blob = JsonUtils.fromJson[Map[String, Any]](negativeFieldLogs.head.blob)
        assert(blob("skippedChecksumWrite") == false)
        val negativeFields = negativeFieldsFromUsageLog(negativeFieldLogs.head.blob)
        assert(negativeFields("numFiles").toString.toLong == -1L)
        assert(negativeFields("tableSizeBytes").toString.toLong == -100L)
      }
    }
  }

  test("incremental checksum with negative deletion vector metrics is not written") {
    withIncrementalCrcNoVerify() {
      withSQLConf(DeltaSQLConf.DELTA_CHECKSUM_DV_METRICS_ENABLED.key -> "true") {
        withTempTable(createTable = false) { tableName =>
          sql(s"CREATE TABLE $tableName (id LONG) USING $tableProvider " +
            s"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
          val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
          val addFile = createTestAddFile(encodedPath = "file1", size = 10L)
          log.startTransaction().commit(Seq(addFile), DeltaOperations.Write(SaveMode.Append))
          assert(log.update().checksumOpt.flatMap(_.numDeletedRecordsOpt).contains(0L))

          // The file is live but never had a DV, so subtracting this DV underflows DV metrics
          // while numFiles and tableSizeBytes stay non-negative.
          val removeWithUnknownDv = addFile
            .copy(deletionVector = DeletionVectorDescriptor.inlineInLog(Array[Byte](1, 2), 3L))
            .removeWithTimestamp()
          val usageLogs = Log4jUsageLogger.track {
            log.startTransaction()
              .commit(Seq(removeWithUnknownDv), DeltaOperations.Truncate())
          }
          val version = log.update().version

          val negativeFieldLogs = filterUsageRecords(usageLogs, negativeChecksumFieldOpType)
          assert(negativeFieldLogs.nonEmpty)
          val negativeFields = negativeFieldsFromUsageLog(negativeFieldLogs.head.blob)
          assert(negativeFields("numDeletedRecords").toString.toLong == -3L)
          assert(negativeFields("numDeletionVectors").toString.toLong == -1L)
          assert(!negativeFields.contains("numFiles"))
          assert(!negativeFields.contains("tableSizeBytes"))

          // Files are keyed by (path, DV id), so the remove does not match the live file and
          // reconstruction still sees it. The CRC reflects that true state.
          val crc = log.readChecksum(version)
          assert(crc.isDefined)
          assert(crc.get.numFiles == 1L)
          assert(crc.get.tableSizeBytes == 10L)
          assert(crc.get.numDeletedRecordsOpt.forall(_ == 0L))
          assert(crc.get.numDeletionVectorsOpt.forall(_ == 0L))
        }
      }
    }
  }

  test("valid incremental checksum does not report negative fields") {
    withIncrementalCrcNoVerify() {
      withTempTable(createTable = true) { tableName =>
        val log = DeltaLog.forTable(spark, TableIdentifier(tableName))
        val files = (1 to 3).map(i => createTestAddFile(encodedPath = i.toString, size = 10L))
        log.startTransaction().commit(files, DeltaOperations.Write(SaveMode.Append))
        val usageLogs = Log4jUsageLogger.track {
          log.startTransaction()
            .commit(files.map(_.removeWithTimestamp()), DeltaOperations.Truncate())
        }
        val version = log.update().version

        assert(filterUsageRecords(usageLogs, negativeChecksumFieldOpType).isEmpty)
        val crc = log.readChecksum(version)
        assert(crc.isDefined)
        assert(crc.get.numFiles == 0L)
        assert(crc.get.tableSizeBytes == 0L)
      }
    }
  }

  /** `snapshot` served from `checksum` instead of its own checksum. */
  private def withChecksum(snapshot: Snapshot, checksum: VersionChecksum): Snapshot =
    new Snapshot(
      path = snapshot.path,
      version = snapshot.version,
      logSegment = snapshot.logSegment,
      deltaLog = snapshot.deltaLog,
      checksumOpt = Some(checksum)
    )

  test("Snapshot.setTransactions and Snapshot.domainMetadata reject duplicated keys") {
    withCrcTable { tableName =>
      spark.range(1).write.format("delta").saveAsTable(tableName)
      val snapshot = freshSnapshot(tableName)
      val checksum = snapshot.checksumOpt.getOrElse(snapshot.computeChecksum)
      // app1 and domain1 appear twice in the checksum the snapshot is served from.
      val txns = Seq(
        SetTransaction("app1", 1L, Some(1L)),
        SetTransaction("app2", 1L, Some(1L)),
        SetTransaction("app1", 2L, Some(2L)))
      val domains = Seq(
        DomainMetadata("domain1", "{}", removed = false),
        DomainMetadata("domain2", "{}", removed = false),
        DomainMetadata("domain1", """{"a":1}""", removed = false))
      val duplicated = withChecksum(snapshot,
        checksum.copy(setTransactions = Some(txns), domainMetadata = Some(domains)))

      def assertRejected(kind: String, key: String, read: () => Any): Unit = {
        val logs = Log4jUsageLogger.track {
          val error = intercept[DeltaIllegalStateException](read())
          checkError(
            exception = error,
            condition = "INTERNAL_ERROR",
            sqlState = Some("XX000"),
            parameters = Map("message" ->
              s"The snapshot at version ${snapshot.version} has 1 duplicated keys in its $kind."))
          assert(!error.getMessage.contains(key), error)
        }
        val records = filterUsageRecords(logs, "delta.assertions.snapshot.duplicateTxnOrDomainKeys")
        assert(records.size == 1)
        assert(!records.head.blob.contains(key), records.head.blob)
      }
      val reads = Seq(
        ("setTransactions", "app1", () => duplicated.setTransactions),
        ("domainMetadata", "domain1", () => duplicated.domainMetadata))

      // A rejected result is never remembered as checked: every read fails again.
      reads.foreach { case (kind, key, read) =>
        assertRejected(kind, key, read)
        assertRejected(kind, key, read)
      }

      // With the check off, the duplicated keys are returned as they are.
      withSQLConf(
          DeltaSQLConf.DELTA_SNAPSHOT_REJECT_DUPLICATE_TXN_AND_DOMAIN_KEYS.key -> "false") {
        assert(duplicated.setTransactions == txns)
        assert(duplicated.domainMetadata == domains)
      }
      // A read with the check off does not count as checked: with the check on again, it fails.
      reads.foreach { case (kind, key, read) => assertRejected(kind, key, read) }

      // Results without duplicated keys pass the check.
      val unique = withChecksum(snapshot, checksum.copy(
        setTransactions = Some(txns.take(2)), domainMetadata = Some(domains.take(2))))
      assert(unique.setTransactions == txns.take(2))
      assert(unique.domainMetadata == domains.take(2))
      // A result that passed is checked once per snapshot: later reads return the same object.
      assert(unique.setTransactions eq unique.setTransactions)
      assert(unique.domainMetadata eq unique.domainMetadata)
    }
  }

  test("a checksum with duplicated txn or domain keys is not written") {
    val rejectDuplicateKeys = DeltaSQLConf.DELTA_SNAPSHOT_REJECT_DUPLICATE_TXN_AND_DOMAIN_KEYS.key
    // The rejection checks below depend on the check being on, so pin it. The checksum write
    // reads setTransactions and domainMetadata through the IfKnown accessors, which serve the
    // injected checksum only on the fast query path and, for setTransactions, only when reads
    // from the CRC are on, so pin those too.
    withSQLConf(
        rejectDuplicateKeys -> "true",
        DeltaSQLConf.FAST_QUERY_PATH_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_READ_SET_TRANSACTIONS_FROM_CRC.key -> "true") {
      withCrcTable { tableName =>
        spark.range(1).write.format("delta").saveAsTable(tableName)
        val snapshot = freshSnapshot(tableName)
        val log = snapshot.deltaLog
        val checksum = snapshot.checksumOpt.getOrElse(snapshot.computeChecksum)
        val crcPath = FileNames.checksumFile(log.logPath, snapshot.version)
        val fs = crcPath.getFileSystem(log.newDeltaHadoopConf())
        val txns = Seq(
          SetTransaction("app1", 1L, Some(1L)),
          SetTransaction("app2", 1L, Some(1L)),
          SetTransaction("app1", 2L, Some(2L)))
        val domains = Seq(
          DomainMetadata("domain1", "{}", removed = false),
          DomainMetadata("domain2", "{}", removed = false),
          DomainMetadata("domain1", """{"a":1}""", removed = false))

        // Writes the post-commit checksum of `snapshot` served from a checksum with `txnsToWrite`
        // and `domainsToWrite`, as the ChecksumHook does, in place of the table's own checksum.
        def writeChecksum(
            txnsToWrite: Seq[SetTransaction],
            domainsToWrite: Seq[DomainMetadata]): Seq[UsageRecord] = {
          fs.delete(crcPath, false)
          val served = withChecksum(snapshot, checksum.copy(
            setTransactions = Some(txnsToWrite), domainMetadata = Some(domainsToWrite)))
          Log4jUsageLogger.track {
            ChecksumHook.WriteChecksum(spark, log, "txn-id", served)
          }
        }

        // Reads the checksum file `writeChecksum` wrote. DeltaLog.readChecksum is not used: it can
        // serve the checksum of the commit from the cached snapshot hint (for example for Unity
        // Catalog managed tables) instead of reading the file.
        def readWrittenChecksum(): VersionChecksum =
          JsonUtils.mapper.readValue[VersionChecksum](
            log.store.read(crcPath, log.newDeltaHadoopConf()).head)

        // Each duplicated kind fails the check before the write, so no checksum is written, and
        // neither the failed write event nor the assertion event carries the key.
        Seq(
          ("setTransactions", "app1", txns, domains.take(2)),
          ("domainMetadata", "domain1", txns.take(2), domains)
        ).foreach { case (kind, key, txnsToWrite, domainsToWrite) =>
          val logs = writeChecksum(txnsToWrite, domainsToWrite)
          assert(!fs.exists(crcPath), kind)
          val records =
            filterUsageRecords(logs, "delta.assertions.snapshot.duplicateTxnOrDomainKeys")
          assert(records.size == 1, kind)
          val blob = JsonUtils.fromJson[Map[String, Any]](records.head.blob)
          assert(blob("kind") == kind)
          assert(blob("numDuplicates").toString.toInt == 1)
          assert(!records.head.blob.contains(key), records.head.blob)
          val writes = filterUsageRecords(logs, "delta.checksum.write")
          assert(writes.size == 1, kind)
          val writeBlob = JsonUtils.fromJson[Map[String, Any]](writes.head.blob)
          assert(writeBlob("operationSucceeded") == false)
          assert(!writes.head.blob.contains(key), writes.head.blob)
        }

        // With the check off, the duplicated keys are written as they are.
        withSQLConf(rejectDuplicateKeys -> "false") {
          writeChecksum(txns, domains)
        }
        val written = readWrittenChecksum()
        assert(written.setTransactions.contains(txns))
        assert(written.domainMetadata.contains(domains))

        // A checksum without duplicated keys is written.
        writeChecksum(txns.take(2), domains.take(2))
        val unique = readWrittenChecksum()
        assert(unique.setTransactions.contains(txns.take(2)))
        assert(unique.domainMetadata.contains(domains.take(2)))
      }
    }
  }
}

class ChecksumWithCatalogOwnedBatch1Suite extends ChecksumSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class ChecksumWithCatalogOwnedBatch2Suite extends ChecksumSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class ChecksumWithCatalogOwnedBatch100Suite extends ChecksumSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}

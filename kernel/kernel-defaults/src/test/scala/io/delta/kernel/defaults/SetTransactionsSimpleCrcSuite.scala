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
package io.delta.kernel.defaults

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.Optional

import scala.jdk.CollectionConverters._

import io.delta.kernel.{Operation, TableManager, Transaction}
import io.delta.kernel.Snapshot.ChecksumWriteMode
import io.delta.kernel.commit.{CommitFailedException, Committer}
import io.delta.kernel.data.Row
import io.delta.kernel.defaults.utils.WriteUtils
import io.delta.kernel.engine.Engine
import io.delta.kernel.hook.PostCommitHook.PostCommitHookType
import io.delta.kernel.internal.{SnapshotImpl, TableConfig, TransactionImpl}
import io.delta.kernel.internal.actions.{SetTransaction => KernelSetTransaction}
import io.delta.kernel.internal.actions.SingleAction.createTxnSingleAction
import io.delta.kernel.internal.checksum.{ChecksumReader, ChecksumUtils}
import io.delta.kernel.internal.commit.DefaultFileSystemManagedTableOnlyCommitter
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.utils.CloseableIterable.inMemoryIterable
import io.delta.kernel.utils.FileStatus

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, RecordChecksum, Snapshot, VersionChecksum}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, SetTransaction}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.JsonUtils

import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/**
 * Checks the setTransactions of the CRC that Kernel builds for a commit (the SIMPLE CRC) against
 * Delta Spark's. Each test commits with Kernel and writes the CRC with the CHECKSUM_SIMPLE hook.
 * [[checkedSetTransactions]] then derives the CRC of the same commit as a Delta Spark commit does,
 * with `RecordChecksum.incrementallyDeriveChecksum`, which takes the list from
 * `incrementallyComputeSetTransactions`: from the CRC that the commit read and the actions in
 * Kernel's commit file. Readers answer an app's latest transaction version from this list, so a
 * wrong list silently breaks idempotent writes.
 */
class SetTransactionsSimpleCrcSuite extends AnyFunSuite with WriteUtils {

  private val retentionKey = TableConfig.SET_TRANSACTION_RETENTION.getKey

  private def txnRows(txns: (String, Long)*): Seq[Row] = txns.map { case (appId, version) =>
    createTxnSingleAction(
      new KernelSetTransaction(
        appId,
        version,
        Optional.of[java.lang.Long](System.currentTimeMillis())).toRow)
  }

  private def commitFile(path: String, version: Long): Path =
    Paths.get(path, "_delta_log", f"$version%020d.json")

  private def crcFile(path: String, version: Long): Path =
    Paths.get(path, "_delta_log", f"$version%020d.crc")

  /** Commits the rows, writes the commit's SIMPLE CRC with its hook and returns its version. */
  private def commitWithSimpleCrc(engine: Engine, txn: Transaction, rows: Seq[Row]): Long = {
    val result = txn.commit(engine, inMemoryIterable(toCloseableIterator(rows.iterator.asJava)))
    val simpleCrcHooks =
      result.getPostCommitHooks.asScala.filter(_.getType == PostCommitHookType.CHECKSUM_SIMPLE)
    // Kernel builds a SIMPLE CRC only from the CRC at the version before the commit.
    assert(simpleCrcHooks.size === 1)
    simpleCrcHooks.foreach(_.threadSafeInvoke(engine))
    result.getVersion
  }

  private def latest(path: String, engine: Engine): SnapshotImpl =
    TableManager.loadSnapshot(path).build(engine).asInstanceOf[SnapshotImpl]

  private def create(path: String, engine: Engine, rows: Seq[Row]): Unit =
    commitWithSimpleCrc(
      engine,
      TableManager.buildCreateTableTransaction(path, testSchema, "test").build(engine),
      rows)

  private def write(path: String, engine: Engine, rows: Seq[Row]): Unit =
    commitWithSimpleCrc(
      engine,
      latest(path, engine).buildUpdateTableTransaction("test", Operation.WRITE).build(engine),
      rows)

  /**
   * A WRITE that sets or unsets delta.setTransactionRetentionDuration. Kernel's builders cannot
   * change the property, which TableConfig leaves out of VALID_PROPERTIES, so the transaction gets
   * its new metadata directly.
   */
  private def writeWithRetention(
      path: String,
      engine: Engine,
      retention: Option[String],
      rows: Seq[Row]): Unit = {
    val snapshot = latest(path, engine)
    val metadata = retention match {
      case Some(duration) =>
        snapshot.getMetadata.withMergedConfiguration(Map(retentionKey -> duration).asJava)
      case None => snapshot.getMetadata.withConfigurationKeysUnset(Set(retentionKey).asJava)
    }
    val txn = new TransactionImpl(
      false, /* isCreateOrReplace */
      snapshot.getDataPath,
      Optional.of(snapshot),
      "test",
      Operation.WRITE,
      false, /* isBlindAppend */
      Optional.empty(), /* newProtocol */
      Optional.of(metadata),
      snapshot.getCommitter,
      Optional.empty(), /* setTxnOpt */
      Optional.empty(), /* newClusteringColumnsOpt */
      Optional.empty(), /* maxRetriesOpt */
      0, /* logCompactionInterval */
      () => System.currentTimeMillis())
    commitWithSimpleCrc(engine, txn, rows)
  }

  /** Rewrites the CRC at `version` without its setTransactions field. */
  private def removeSetTransactions(engine: Engine, path: String, version: Long): Unit = {
    val crc = OBJ_MAPPER.readTree(Files.readAllBytes(crcFile(path, version)))
      .asInstanceOf[ObjectNode]
    crc.remove("setTransactions")
    // Delete through the engine, which also deletes the file system's own checksum of the file.
    engine.getFileSystemClient.delete(crcFile(path, version).toString)
    Files.write(crcFile(path, version), (crc.toString + "\n").getBytes(UTF_8))
  }

  /** Kernel's setTransactions in its CRC at `version`, as appId -> version, or None if unknown. */
  private def kernelSetTransactions(
      engine: Engine,
      path: String,
      version: Long): Option[Map[String, Long]] =
    ChecksumReader.tryReadChecksumFile(engine, FileStatus.of(crcFile(path, version).toString))
      .get()
      .getSetTransactions
      .toScala
      .map(_.asScala.map(txn => txn.getAppId -> txn.getVersion).toMap)

  /**
   * The setTransactions that a Delta Spark commit of Kernel's commit file at `version` writes in
   * its CRC: derived from the CRC at `version - 1`, or from a new table at version 0.
   */
  private def deltaSparkSetTransactions(path: String, version: Long): Option[Map[String, Long]] = {
    // The defaults this suite compares Kernel's rules with, which a failed check of Delta Spark's
    // incremental CRC turns off for the rest of the session.
    spark.conf.set(DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key, "true")
    spark.conf.set(DeltaSQLConf.DELTA_WRITE_SET_TRANSACTIONS_IN_CRC.key, "true")
    spark.conf.set(
      DeltaSQLConf.DELTA_MAX_SET_TRANSACTIONS_IN_CRC.key,
      ChecksumUtils.DEFAULT_SET_TRANSACTIONS_IN_CRC_THRESHOLD.toString)
    val actions = Files.readAllLines(commitFile(path, version)).asScala.map(Action.fromJson).toSeq
    val operation = actions.collectFirst { case commitInfo: CommitInfo => commitInfo.operation }
    // A table that Delta Spark never creates, for the snapshot before a create.
    val newTable = DeltaLog.forTable(spark, s"$path/delta-spark-new-table")
    val previousVersionState: Either[Snapshot, VersionChecksum] =
      if (version == 0) {
        Left(newTable.update())
      } else {
        val crcJson = new String(Files.readAllBytes(crcFile(path, version - 1)), UTF_8)
        Right(JsonUtils.fromJson[VersionChecksum](crcJson))
      }
    val recordChecksum = new RecordChecksum {
      override val deltaLog: DeltaLog = newTable
      override protected def spark: SparkSession = SetTransactionsSimpleCrcSuite.this.spark
    }
    val derived = recordChecksum.incrementallyDeriveChecksum(
      spark = spark,
      deltaLog = newTable,
      versionToCompute = version,
      actions = actions,
      metadataOpt = None,
      protocolOpt = None,
      operationName = operation.get,
      txnIdOpt = None,
      previousVersionState = previousVersionState,
      includeAddFilesInCrc = false)
    derived match {
      case Right(checksum) =>
        checksum.setTransactions.map(_.map(txn => txn.appId -> txn.version).toMap)
      case Left(reason) => fail(s"Delta Spark cannot derive the CRC at version $version: $reason")
    }
  }

  /** Kernel's setTransactions at `version`, after checking that Delta Spark derives the same. */
  private def checkedSetTransactions(
      engine: Engine,
      path: String,
      version: Long): Option[Map[String, Long]] = {
    val kernel = kernelSetTransactions(engine, path, version)
    assert(kernel === deltaSparkSetTransactions(path, version), s"at version $version")
    kernel
  }

  test("a create lists the SetTransactions it commits") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L, "b" -> 1L))
      assert(checkedSetTransactions(engine, path, 0) === Some(Map("a" -> 1L, "b" -> 1L)))
    }
  }

  test("a commit's SetTransactions replace the entries of their apps") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L, "b" -> 1L))
      // One SetTransaction from withTransactionId and one among the data actions, which is how a
      // connector commits several apps' transactions in one commit.
      val txn = latest(path, engine).buildUpdateTableTransaction("test", Operation.WRITE)
        .withTransactionId("a", 2L)
        .build(engine)
      commitWithSimpleCrc(engine, txn, txnRows("c" -> 1L))
      assert(
        checkedSetTransactions(engine, path, 1) === Some(Map("a" -> 2L, "b" -> 1L, "c" -> 1L)))
    }
  }

  test("the list stays unknown after a CRC without setTransactions") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L))
      removeSetTransactions(engine, path, 0)
      write(path, engine, txnRows("b" -> 1L))
      assert(checkedSetTransactions(engine, path, 1) === None)
    }
  }

  test("a commit that sets delta.setTransactionRetentionDuration leaves the list unknown") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L))
      assert(checkedSetTransactions(engine, path, 0) === Some(Map("a" -> 1L)))
      writeWithRetention(path, engine, Some("interval 1 hours"), txnRows("b" -> 1L))
      assert(checkedSetTransactions(engine, path, 1) === None)
    }
  }

  test("a commit on a CRC with delta.setTransactionRetentionDuration leaves the list unknown") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L))
      writeWithRetention(path, engine, Some("interval 1 hours"), txnRows("b" -> 1L))
      // A full replay lists the SetTransactions of a table with a retention duration that have
      // not expired, so replace the CRCs with a FULL CRC at version 1 that lists both apps.
      Seq(0L, 1L).foreach(v => engine.getFileSystemClient.delete(crcFile(path, v).toString))
      latest(path, engine).writeChecksum(engine, ChecksumWriteMode.FULL)
      assert(kernelSetTransactions(engine, path, 1) === Some(Map("a" -> 1L, "b" -> 1L)))
      writeWithRetention(path, engine, None, txnRows("c" -> 1L))
      assert(checkedSetTransactions(engine, path, 2) === None)
    }
  }

  test("the list becomes unknown once it would hold more than 100 apps") {
    withTempDirAndEngine { (path, engine) =>
      val threshold = ChecksumUtils.DEFAULT_SET_TRANSACTIONS_IN_CRC_THRESHOLD
      create(path, engine, txnRows((1L until threshold).map(i => s"app-$i" -> 1L): _*))
      write(path, engine, txnRows(s"app-$threshold" -> 1L))
      assert(checkedSetTransactions(engine, path, 1).map(_.size) === Some(threshold.toInt))
      write(path, engine, txnRows(s"app-${threshold + 1}" -> 1L))
      assert(checkedSetTransactions(engine, path, 2) === None)
    }
  }

  test("a commit with two SetTransactions for one app leaves the list unknown") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L))
      write(path, engine, txnRows("a" -> 2L, "a" -> 3L))
      assert(kernelSetTransactions(engine, path, 1) === None)
      // Delta Spark does not commit such a pair, so none of its CRCs lists either one.
      val deltaSparkTable = s"$path/delta-spark-table"
      spark.range(1).write.format("delta").save(deltaSparkTable)
      val error = intercept[IllegalArgumentException] {
        DeltaLog.forTable(spark, deltaSparkTable).startTransaction().commit(
          Seq(SetTransaction("a", 2L, None), SetTransaction("a", 3L, None)),
          DeltaOperations.ManualUpdate)
      }
      assert(error.getMessage.contains("have the same appId a"))
    }
  }

  test("after a conflict, the list starts from the CRC of the winning commit") {
    withTempDirAndEngine { (path, engine) =>
      create(path, engine, txnRows("a" -> 1L))
      val snapshot = latest(path, engine)
      val loser = snapshot.buildUpdateTableTransaction("test", Operation.WRITE).build(engine)
      val winner = snapshot.buildUpdateTableTransaction("test", Operation.WRITE).build(engine)
      commitWithSimpleCrc(engine, winner, txnRows("b" -> 1L))
      assert(commitWithSimpleCrc(engine, loser, txnRows("c" -> 1L)) === 2L)
      assert(
        checkedSetTransactions(engine, path, 2) === Some(Map("a" -> 1L, "b" -> 1L, "c" -> 1L)))
    }
  }

  test("a retried commit lists its SetTransactions once") {
    withTempDirAndEngine { (path, engine) =>
      var firstAttempt = true
      val committer: Committer = (commitEngine, actions, metadata) => {
        if (firstAttempt) {
          firstAttempt = false
          // Writing the actions collects their SetTransactions before the attempt fails.
          actions.asScala.foreach(_ => ())
          throw new CommitFailedException(true, false, "retryable failure without a conflict")
        }
        DefaultFileSystemManagedTableOnlyCommitter.INSTANCE.commit(commitEngine, actions, metadata)
      }
      val txn = TableManager.buildCreateTableTransaction(path, testSchema, "test")
        .withCommitter(committer)
        .withMaxRetries(1)
        .build(engine)
      commitWithSimpleCrc(engine, txn, txnRows("a" -> 1L))
      assert(checkedSetTransactions(engine, path, 0) === Some(Map("a" -> 1L)))
    }
  }
}

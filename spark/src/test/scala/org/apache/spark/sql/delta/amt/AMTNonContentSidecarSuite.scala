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

package org.apache.spark.sql.delta.amt

import java.io.File
import java.nio.file.Files
import java.util.UUID

import com.databricks.spark.util.{Log4jUsageLogger, MetricDefinitions, UsageRecord}
import org.apache.spark.sql.delta.{AdaptiveMetadataPreviewTableFeature, AdaptiveMetadataTableFeature, CommitStats, DeltaConfigs, DeltaIllegalStateException, DeltaLog, DeltaOperations, DeltaTestUtils, Snapshot, TableFeature, VersionChecksum}
import org.apache.spark.sql.delta.actions.{Action, AddFile, Checkpoint, DomainMetadata, SetTransaction, SidecarFile, SidecarType, SingleAction}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}

import org.apache.spark.SparkException
import org.apache.spark.sql.Row

/**
 * Tests of the AMT non-content (txn and domain metadata) sidecars:
 *  - the write policy of [[AMTNonContentSidecarWriter]] (thresholds, chunking, always-inline
 *    domains, the write switch), on full and incremental manifest commits; these tests lower both
 *    thresholds to 3 and the per-sidecar cap to 2, so a handful of entries exercises spilling and
 *    chunking, and separate tests cover the real default boundaries;
 *  - the reuse of an unchanged kind's sidecars by incremental writes, and the cases that
 *    recompute the kind instead (a change, untagged or split kinds, the current confs), and the
 *    duplicate-key check on a recomputed kind;
 *  - the read path: snapshot state reconstruction, the incremental AMT writer base, and the
 *    read-time checks, on hand-built sidecars that lay a writer-produced checkpoint out as
 *    another writer may (default confs, so the writer itself keeps everything inline);
 *  - the set transaction retention of incremental AMT writes, which must hold the same txns as
 *    the snapshot and a full rewrite;
 *  - the parallel sidecar write, which overlaps the content tree write and must give the same
 *    checkpoints as the sequential one, and its failure handling.
 */
class AMTNonContentSidecarSuite extends AMTCheckpointTestBase {


  // Only `adaptiveMetadata-dev` tables write non-content sidecars (see
  // AMTNonContentSidecarWriter.writeSidecarsIfNeeded), so the tables of this suite have that
  // feature.
  override protected def amtTableFeature: TableFeature = AdaptiveMetadataTableFeature

  /** Runs `body` on a fresh AMT table (one data file, no checkpoint yet). */
  private def withTestTable(name: String)(body: => Unit): Unit = {
    withTable(name) {
      createAMTTable(name, checkpointInterval = Int.MaxValue)
      sql(s"INSERT INTO $name VALUES (1)")
      body
    }
  }

  private def txn(i: Int, version: Long = 1L, lastUpdated: Option[Long] = None): SetTransaction =
    SetTransaction(appId = f"app-$i%03d", version = version, lastUpdated = lastUpdated)

  private def userDomain(i: Int, removed: Boolean = false): DomainMetadata =
    DomainMetadata(domain = f"user.domain$i%03d", configuration = s"""{"i":$i}""", removed)

  private def commit(
      name: String,
      txns: Seq[SetTransaction],
      domains: Seq[DomainMetadata] = Nil): Unit =
    deltaLogForName(name).startTransaction().commit(txns ++ domains, DeltaOperations.ManualUpdate)

  /** Commits an OPTIMIZE CHECKPOINT and returns the Checkpoint action it wrote. */
  private def checkpoint(name: String, incremental: Boolean): Checkpoint = {
    val deltaLog = deltaLogForName(name)
    commitCheckpoint(deltaLog, incremental)
    val version = deltaLog.update().version
    checkpointAt(deltaLog, version).getOrElse(fail(s"No Checkpoint at v$version"))
  }

  /** Whether `domain` is one of the user domains that the tests commit (see [[userDomain]]). */
  private def isUserDomain(domain: String): Boolean = domain.startsWith("user.")

  private def userDomains(dms: Iterable[DomainMetadata]): Set[DomainMetadata] =
    dms.filter(dm => isUserDomain(dm.domain)).toSet

  /**
   * Writes `rows` as one parquet sidecar file of type `sidecarType` under `_delta_log/_sidecars/`
   * and returns its reference. `numEntriesTag` is the count tag to record, None for no tag.
   */
  private def writeSidecar(
      deltaLog: DeltaLog,
      sidecarType: String,
      rows: Seq[SingleAction])(
      numEntriesTag: Option[Long] = Some(rows.size.toLong)): SidecarFile = {
    import org.apache.spark.sql.delta.implicits._
    val sidecarDir = new File(FileNames.sidecarDirPath(deltaLog.logPath).toUri)
    sidecarDir.mkdirs()
    val target = new File(sidecarDir, s"$sidecarType-test-${UUID.randomUUID()}.parquet")
    withTempDir { dir =>
      val out = new File(dir, "out")
      spark.createDataset(rows).coalesce(1).write.parquet(out.getAbsolutePath)
      val parts = out.listFiles().filter(_.getName.endsWith(".parquet"))
      assert(parts.length == 1, s"expected one parquet file, found ${parts.toSeq}")
      Files.copy(parts.head.toPath, target.toPath)
    }
    SidecarFile(
      path = target.getName,
      sizeInBytes = target.length(),
      modificationTime = target.lastModified(),
      tags = numEntriesTag.map(n => Map(AMTNonContentSidecars.NUM_ENTRIES_TAG -> n.toString))
        .orNull,
      `type` = Some(sidecarType))
  }

  private def txnSidecar(deltaLog: DeltaLog, txns: Seq[SetTransaction]): SidecarFile =
    writeSidecar(deltaLog, SidecarType.Type.Txn, txns.map(t => SingleAction(txn = t)))()

  private def domainSidecar(deltaLog: DeltaLog, domains: Seq[DomainMetadata]): SidecarFile =
    writeSidecar(
      deltaLog,
      SidecarType.Type.DomainMetadata,
      domains.map(d => SingleAction(domainMetadata = d)))()

  /** `cp` with its inline txns, inline domain metadata and sidecars replaced. */
  private def rebuilt(
      cp: Checkpoint,
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata],
      sidecars: Seq[SidecarFile]): Checkpoint =
    Checkpoint(
      version = cp.version,
      contentRoot = cp.contentRoot,
      protocol = cp.protocol,
      metaData = cp.metaData,
      domainMetadata = domainMetadata,
      txns = txns,
      sidecars = sidecars)

  /**
   * `cp` rebuilt the way a sidecar writer lays it out: every txn in txn sidecars of at most
   * `perSidecar` entries, every user domain in one domain metadata sidecar, and only the other
   * domains (like the system domains) left inline.
   */
  private def spilled(deltaLog: DeltaLog, cp: Checkpoint, perSidecar: Int = 2): Checkpoint = {
    val (spillableDomains, inlineDomains) =
      cp.domainMetadata.partition(dm => isUserDomain(dm.domain))
    val txnSidecars = cp.txns.sortBy(_.appId).grouped(perSidecar).map(txnSidecar(deltaLog, _))
    val domainSidecars =
      if (spillableDomains.isEmpty) Nil else Seq(domainSidecar(deltaLog, spillableDomains))
    rebuilt(cp, txns = Nil, domainMetadata = inlineDomains,
      sidecars = txnSidecars.toSeq ++ domainSidecars)
  }

  /**
   * `snapshot` served from its AMT checkpoint rewritten by `edit`, as if that checkpoint had been
   * written that way. With the default `checksumOpt` of None, its txns and domains come from state
   * reconstruction.
   */
  private def withEditedCheckpoint(
      snapshot: Snapshot,
      checksumOpt: Option[VersionChecksum] = None)(
      edit: Checkpoint => Checkpoint): Snapshot = {
    val provider = amtProvider(snapshot).getOrElse(fail("expected an AMT checkpoint provider"))
    val edited = AMTCheckpointProvider(
      manifestCommitVersion = provider.manifestCommitVersion,
      checkpointAction = edit(provider.checkpointAction),
      leaves = provider.leaves,
      tableRoot = provider.tableRoot)
    new Snapshot(
      path = snapshot.path,
      version = snapshot.version,
      logSegment = snapshot.logSegment.copy(checkpointProvider = edited),
      deltaLog = snapshot.deltaLog,
      checksumOpt = checksumOpt
    )
  }

  /** Txns and domains as snapshot state reconstruction sees them (the checkpoint read path). */
  private def reconstructed(snapshot: Snapshot): (Set[SetTransaction], Set[DomainMetadata]) = {
    val actions = snapshot.stateDS.collect()
    (actions.flatMap(a => Option(a.txn)).toSet,
      actions.flatMap(a => Option(a.domainMetadata)).toSet)
  }

  /** Asserts that `actual` holds exactly the txns and domain metadata of `expected`. */
  private def assertSameNonContentState(actual: Snapshot, expected: Snapshot): Unit = {
    assert(actual.setTransactions.toSet == expected.setTransactions.toSet)
    assert(actual.domainMetadata.toSet == expected.domainMetadata.toSet)
    assert(reconstructed(actual) == reconstructed(expected))
  }

  private def loadTxns(deltaLog: DeltaLog, checkpoint: Checkpoint): Seq[SetTransaction] =
    AMTNonContentSidecarReader.loadSidecarActions(deltaLog, checkpoint)
      .getOrElse(fail("expected sidecar actions"))
      .collect()
      .map(_.txn)
      .toSeq

  /** The messages of `error` and all its causes, joined. */
  private def allMessages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  private def countRecords(logs: Seq[UsageRecord], suffix: String): Int =
    DeltaTestUtils.filterUsageRecords(logs, s"delta.assertions.$suffix").size

  /**
   * Runs the incremental writer directly on `name`'s current AMT with its loaded base edited by
   * `edit`, as if the old checkpoint had been written that way, and returns the new checkpoint
   * (not committed).
   */
  private def writeIncrementalOnEditedBase(
      name: String,
      actionsToCommit: Seq[Action] = Nil,
      minSetTransactionRetentionTimestamp: Option[Long] = None)(
      edit: BaseAMTActionsResult => BaseAMTActionsResult): Checkpoint =
    writeIncrementalResultOnEditedBase(
      name, actionsToCommit, minSetTransactionRetentionTimestamp)(edit).checkpoint

  /**
   * Like [[writeIncrementalOnEditedBase]], but returns the whole write result, with its AMT write
   * metrics.
   */
  private def writeIncrementalResultOnEditedBase(
      name: String,
      actionsToCommit: Seq[Action] = Nil,
      minSetTransactionRetentionTimestamp: Option[Long] = None)(
      edit: BaseAMTActionsResult => BaseAMTActionsResult): AMTWriteResult = {
    val deltaLog = deltaLogForName(name)
    val snapshot = deltaLog.update()
    val provider = amtProvider(snapshot).getOrElse(fail("expected an AMT checkpoint provider"))
    val real = new BaseAMTCheckpointActionsProvider(spark, deltaLog, provider)
    val edited = new BaseAMTActionsProvider {
      override def loadWithoutLiveRootDataRows(): BaseAMTActionsResult =
        edit(real.loadWithoutLiveRootDataRows())
      override def readLiveRootDataRows(): AMTRows = real.readLiveRootDataRows()
    }
    val oldVersion = provider.checkpointAction.contentRoot.version
    new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
      oldAMTActionsProvider = edited,
      intermediateLogCommits =
        snapshot.logSegment.deltas.filter(f => FileNames.getFileVersion(f) > oldVersion),
      attemptVersion = snapshot.version + 1,
      actionsToCommit = actionsToCommit,
      snapshotId = 1L,
      trigger = AMTTriggerMode.CheckpointIntervalIncremental.name,
      minSetTransactionRetentionTimestamp = minSetTransactionRetentionTimestamp)
  }

  // ---- Write policy of the non-content sidecar writer. ----

  private val smallThreshold = 3
  private val smallMaxPerSidecar = 2

  /** Both thresholds at 3 and the per-sidecar cap at 2. */
  private val smallSidecarConfs: Seq[(String, String)] = Seq(
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD.key -> smallThreshold.toString,
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_DOMAIN_METADATA_THRESHOLD.key -> smallThreshold.toString,
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR.key -> smallMaxPerSidecar.toString)

  /** [[withTestTable]] under [[smallSidecarConfs]]. */
  private def withSmallSidecarTable(name: String)(body: => Unit): Unit =
    withConf(smallSidecarConfs: _*)(withTestTable(name)(body))

  private def txnSidecars(cp: Checkpoint): Seq[SidecarFile] =
    AMTNonContentSidecars.sidecarsOfType(cp, SidecarType.Type.Txn)

  private def dmSidecars(cp: Checkpoint): Seq[SidecarFile] =
    AMTNonContentSidecars.sidecarsOfType(cp, SidecarType.Type.DomainMetadata)

  private def sidecarPaths(sidecars: Seq[SidecarFile]): Set[String] = sidecars.map(_.path).toSet

  /**
   * The Checkpoint actions of every commit of the clone target `name` so far, that is those the
   * CLONE wrote. There is at least one, so the caller checks the CLONE's own AMT checkpoint.
   */
  private def cloneCommitCheckpoints(name: String): Seq[Checkpoint] = {
    val deltaLog = deltaLogForName(name)
    val checkpoints = (0L to deltaLog.update().version).flatMap(checkpointAt(deltaLog, _))
    assert(checkpoints.nonEmpty, s"the CLONE of $name wrote no AMT checkpoint")
    checkpoints
  }

  /** A snapshot rebuilt from storage, so it reads the AMT checkpoint and its sidecars. */
  private def freshSnapshot(name: String, versionOpt: Option[Long] = None): Snapshot = {
    DeltaLog.clearCache()
    val deltaLog = deltaLogForName(name)
    versionOpt.map(deltaLog.getSnapshotAt(_)).getOrElse(deltaLog.update())
  }

  /**
   * Asserts the layout of the sidecars of one type of a checkpoint: chunks of `maxPerSidecar`
   * entries (the last one smaller) whose count tags match the rows, keys sorted across the
   * sidecars in reference order, and every file present under `_delta_log/_sidecars/`.
   */
  private def assertSidecarLayout(
      name: String,
      sidecars: Seq[SidecarFile],
      sidecarType: String,
      expectedEntries: Int,
      maxPerSidecar: Int = smallMaxPerSidecar): Unit = {
    val deltaLog = deltaLogForName(name)
    val expectedSizes = (1 to expectedEntries).grouped(maxPerSidecar).map(_.size.toLong).toSeq
    assert(sidecars.map(AMTNonContentSidecars.numEntries(_).getOrElse(-1L)) == expectedSizes)
    assert(sidecars.forall(_.`type`.contains(sidecarType)))
    val sidecarDir = new File(FileNames.sidecarDirPath(deltaLog.logPath).toUri)
    sidecars.foreach { sidecar =>
      val file = new File(sidecarDir, sidecar.path)
      assert(file.isFile, s"missing sidecar ${sidecar.path}")
      assert(file.length() == sidecar.sizeInBytes)
      // The file holds exactly one top-level column, the one named by the sidecar type.
      assert(spark.read.parquet(file.getAbsolutePath).schema.fieldNames.toSeq ==
        Seq(AMTNonContentSidecars.singleActionColumnName(sidecarType)), sidecar.path)
    }
    // Each sidecar is read on its own, so the keys come back in reference order.
    val keys = sidecars.flatMap { sidecar =>
      val sidecarKeys = sidecarType match {
        case SidecarType.Type.Txn =>
          AMTNonContentSidecarReader.readTxnSidecars(deltaLog, Seq(sidecar)).map(_.appId)
        case SidecarType.Type.DomainMetadata =>
          AMTNonContentSidecarReader.readDomainMetadataSidecars(deltaLog, Seq(sidecar))
            .map(_.domain)
      }
      assert(AMTNonContentSidecars.numEntries(sidecar).contains(sidecarKeys.size.toLong))
      sidecarKeys.sorted
    }
    assert(keys == keys.sorted && keys.distinct.size == expectedEntries)
  }

  /** Every txn of `cp`, inline plus sidecar. */
  private def allTxns(name: String, cp: Checkpoint): Seq[SetTransaction] =
    cp.txns ++ AMTNonContentSidecarReader.readTxnSidecars(deltaLogForName(name), cp.sidecars)

  /**
   * The row tracking domain, which the first commit that adds rows to a table writes (it holds the
   * row ID high water mark). It is a system domain, so it always stays inline and counts towards
   * the domain metadata threshold.
   */
  private val rowTrackingDomain = "delta.rowTracking"

  /** The always-inline domains of `snapshot`. */
  private def alwaysInlineDomains(snapshot: Snapshot): Set[String] =
    snapshot.domainMetadata.map(_.domain).filter(AMTNonContentSidecars.isAlwaysInlineDomain).toSet

  testAcrossAMTCheckpointScenarios(
    "a kind exactly at its threshold stays inline",
    "amt_sidecar_at_threshold",
    sqlConfs = smallSidecarConfs)(
    // The insert writes the row tracking domain, which counts towards the domain metadata
    // threshold, so the user domains fill the threshold minus one.
    setup = name => sql(s"INSERT INTO $name VALUES (1)"),
    inlineCheckpointTriggerActionsOrSQL = Some { _ =>
      Left(((1 to smallThreshold).map(txn(_)) ++ (1 until smallThreshold).map(userDomain(_)),
        DeltaOperations.ManualUpdate))
    }) { context =>
    val cp = context.checkpoint
    assert(alwaysInlineDomains(context.postCheckpointSnapshot) == Set(rowTrackingDomain))
    assert(cp.sidecars.isEmpty)
    assert(cp.txns.toSet == (1 to smallThreshold).map(txn(_)).toSet)
    assert(userDomains(cp.domainMetadata) == (1 until smallThreshold).map(userDomain(_)).toSet)
    assert(cp.domainMetadata.size == smallThreshold)
  }

  testAcrossAMTCheckpointScenarios(
    "above the threshold the whole kind spills, chunked by maxEntriesPerSidecar",
    "amt_sidecar_spill",
    sqlConfs = smallSidecarConfs)(
    inlineCheckpointTriggerActionsOrSQL = Some { _ =>
      Left(((1 to 5).map(txn(_)) ++ (1 to 4).map(userDomain(_)), DeltaOperations.ManualUpdate))
    }) { context =>
    val name = context.tableName
    val cp = context.checkpoint
    // 5 txns -> sidecars of 2, 2 and 1; 4 user domains -> sidecars of 2 and 2.
    assert(cp.txns.isEmpty, "a spilled txn kind keeps nothing inline")
    assertSidecarLayout(name, txnSidecars(cp), SidecarType.Type.Txn, expectedEntries = 5)
    assertSidecarLayout(name, dmSidecars(cp), SidecarType.Type.DomainMetadata, expectedEntries = 4)
    // Only the always-inline domains stay inline, all of them.
    assert(cp.domainMetadata.toSet ==
      context.postCheckpointSnapshot.domainMetadata.filterNot(AMTNonContentSidecars.isSpillable)
        .toSet)
    // Files are named <type>-v<checkpoint version>-<uuid>.parquet.
    val namePattern = s"(txn|domainMetadata)-v${cp.version}-[0-9a-f-]{36}\\.parquet".r
    cp.sidecars.foreach { sidecar =>
      assert(namePattern.pattern.matcher(sidecar.path).matches(), sidecar.path)
      assert(sidecar.path.startsWith(s"${sidecar.`type`.get}-"))
    }

    val snapshot = freshSnapshot(name)
    val (readTxns, readDms) = reconstructed(snapshot)
    assert(readTxns == (1 to 5).map(txn(_)).toSet)
    assert(userDomains(readDms) == (1 to 4).map(userDomain(_)).toSet)
    assert(snapshot.setTransactions.toSet == readTxns)
    assert(userDomains(snapshot.domainMetadata) == (1 to 4).map(userDomain(_)).toSet)
    assert(deltaLogForName(name).startTransaction().txnVersion("app-003") == 1L,
      "txn idempotency must see a spilled txn")
  }

  // ---- Reuse of unchanged non-content sidecars by incremental writes. ----

  test("an incremental write reuses the sidecars of the kinds that did not change") {
    withSmallSidecarTable("amt_sidecar_reuse") {
      val name = "amt_sidecar_reuse"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)
      assertSidecarLayout(name, txnSidecars(full), SidecarType.Type.Txn, expectedEntries = 5)
      assertSidecarLayout(name, dmSidecars(full), SidecarType.Type.DomainMetadata, 4)

      // Only data changes: both kinds reference the full checkpoint's sidecars again, twice.
      sql(s"INSERT INTO $name VALUES (2)")
      val dataOnly = checkpoint(name, incremental = true)
      sql(s"INSERT INTO $name VALUES (3)")
      val dataOnlyAgain = checkpoint(name, incremental = true)
      Seq(dataOnly, dataOnlyAgain).foreach { cp =>
        assert(cp.contentRoot.isIncremental.contains(true))
        assert(txnSidecars(cp) == txnSidecars(full))
        assert(dmSidecars(cp) == dmSidecars(full))
        assert(cp.txns.isEmpty)
        assert(userDomains(cp.domainMetadata).isEmpty)
      }
      assert(dataOnlyAgain.domainMetadata.toSet ==
        freshSnapshot(name).domainMetadata.filterNot(AMTNonContentSidecars.isSpillable).toSet)

      // The reused checkpoint and a full rewrite at the same content give the same state.
      val withReuse = freshSnapshot(name)
      val (reusedTxns, reusedDms) = reconstructed(withReuse)
      assert(reusedTxns == (1 to 5).map(txn(_)).toSet)
      assert(userDomains(reusedDms) == (1 to 4).map(userDomain(_)).toSet)
      val reusedSetTransactions = withReuse.setTransactions.toSet
      val reusedDomainMetadata = withReuse.domainMetadata.toSet
      val rewritten = checkpoint(name, incremental = false)
      assert(sidecarPaths(rewritten.sidecars).intersect(sidecarPaths(full.sidecars)).isEmpty)
      val withoutReuse = freshSnapshot(name)
      assert(reconstructed(withoutReuse) == ((reusedTxns, reusedDms)))
      assert(withoutReuse.setTransactions.toSet == reusedSetTransactions)
      assert(withoutReuse.domainMetadata.toSet == reusedDomainMetadata)
    }
  }

  test("an incremental write rewrites only the kind that changed") {
    withSmallSidecarTable("amt_sidecar_reuse_one_kind") {
      val name = "amt_sidecar_reuse_one_kind"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)

      // A txn update and a new txn: the txn kind is written afresh with the updated set, and the
      // domain metadata kind is reused.
      commit(name, txns = Seq(txn(2, version = 2L), txn(6)))
      val txnChanged = checkpoint(name, incremental = true)
      assert(sidecarPaths(txnSidecars(txnChanged)).intersect(sidecarPaths(full.sidecars)).isEmpty)
      assert(txnSidecars(txnChanged).forall(_.path.startsWith(s"txn-v${txnChanged.version}-")))
      assertSidecarLayout(name, txnSidecars(txnChanged), SidecarType.Type.Txn, expectedEntries = 6)
      assert(dmSidecars(txnChanged) == dmSidecars(full))
      val expectedTxns =
        ((1 to 6).filterNot(_ == 2).map(txn(_)) :+ txn(2, version = 2L)).toSet
      assert(allTxns(name, txnChanged).toSet == expectedTxns)

      // A new spillable domain: the domain metadata kind is written afresh, the txn kind reused.
      commit(name, txns = Nil, domains = Seq(userDomain(5)))
      val dmAdded = checkpoint(name, incremental = true)
      assert(txnSidecars(dmAdded) == txnSidecars(txnChanged))
      assert(sidecarPaths(dmSidecars(dmAdded)).intersect(sidecarPaths(full.sidecars)).isEmpty)
      assertSidecarLayout(name, dmSidecars(dmAdded), SidecarType.Type.DomainMetadata, 5)

      // A spillable domain removal also counts as a change of the domain metadata kind.
      commit(name, txns = Nil, domains = Seq(userDomain(1, removed = true)))
      val dmRemoved = checkpoint(name, incremental = true)
      assert(txnSidecars(dmRemoved) == txnSidecars(txnChanged))
      assert(sidecarPaths(dmSidecars(dmRemoved)).intersect(sidecarPaths(dmAdded.sidecars)).isEmpty)
      assertSidecarLayout(name, dmSidecars(dmRemoved), SidecarType.Type.DomainMetadata, 4)

      val (readTxns, readDms) = reconstructed(freshSnapshot(name))
      assert(readTxns == expectedTxns)
      assert(userDomains(readDms) == (2 to 5).map(userDomain(_)).toSet)
    }
  }

  test("a change of an always-inline domain does not force a domain metadata rewrite") {
    withSmallSidecarTable("amt_sidecar_reuse_always_inline") {
      val name = "amt_sidecar_reuse_always_inline"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)
      val systemDomain = DomainMetadata("delta.amtSidecarReuseTest", "{}", removed = false)
      assert(AMTNonContentSidecars.isAlwaysInlineDomain(systemDomain.domain))
      val written = writeIncrementalOnEditedBase(name, actionsToCommit = Seq(systemDomain))(
        identity)
      assert(dmSidecars(written) == dmSidecars(full))
      assert(txnSidecars(written) == txnSidecars(full))
      assert(written.domainMetadata.contains(systemDomain))
      assert(userDomains(written.domainMetadata).isEmpty)
    }
  }

  test("an incremental write reuses a txn kind whose sidecars hold expired txns") {
    withSmallSidecarTable("amt_sidecar_reuse_expired") {
      val name = "amt_sidecar_reuse_expired"
      setTxnRetention(name)
      val txns = retentionTxns()
      commit(name, txns.all)
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      // The old checkpoint as a writer without the retention would have laid it out: all 7 txns,
      // expired ones included, in tagged sidecars of 2, with nothing inline.
      val oldTxnSidecars = txns.all.sortBy(_.appId).grouped(2).map(txnSidecar(deltaLog, _)).toSeq
      val retentionTimestamp = Some(System.currentTimeMillis() - 24L * 60 * 60 * 1000)
      val written = writeIncrementalOnEditedBase(
          name, minSetTransactionRetentionTimestamp = retentionTimestamp) { base =>
        base.copy(inlineSetTransactions = Nil, nonContentSidecars = oldTxnSidecars)
      }
      // Reused unread, so the expired txns stay in the referenced sidecars.
      assert(written.txns.isEmpty)
      assert(txnSidecars(written) == oldTxnSidecars)
      // Readers drop them, as they do for any txn that expires after its checkpoint was written.
      val snapshot = withEditedCheckpoint(deltaLog.update()) { cp =>
        rebuilt(cp, txns = Nil, domainMetadata = cp.domainMetadata, sidecars = written.sidecars)
      }
      assert(snapshot.setTransactions.toSet == txns.live.toSet)
      assert(reconstructed(snapshot)._1 == txns.live.toSet)
    }
  }

  test("untagged sidecars or a kind split across inline and sidecars are recomputed") {
    withSmallSidecarTable("amt_sidecar_reuse_untagged_split") {
      val name = "amt_sidecar_reuse_untagged_split"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val oldPaths = sidecarPaths(full.sidecars)

      // Untagged txn sidecars: the txn kind is read and written afresh; the tagged domain
      // metadata sidecars are reused.
      val untaggedTxnSidecars = (1 to 5).map(txn(_)).grouped(2).map { chunk =>
        writeSidecar(deltaLog, SidecarType.Type.Txn, chunk.map(t => SingleAction(txn = t)))(
          numEntriesTag = None)
      }.toSeq
      val fromUntagged = writeIncrementalOnEditedBase(name) { base =>
        base.copy(nonContentSidecars = untaggedTxnSidecars ++ dmSidecars(full))
      }
      assert(sidecarPaths(txnSidecars(fromUntagged))
        .intersect(sidecarPaths(untaggedTxnSidecars) ++ oldPaths).isEmpty)
      assertSidecarLayout(name, txnSidecars(fromUntagged), SidecarType.Type.Txn, 5)
      assert(dmSidecars(fromUntagged) == dmSidecars(full))

      // Both kinds split across inline entries and sidecars: both are read and written afresh.
      // Each kind's sidecars are tagged, sum to 4 (above the threshold of 3) and hold at most 2
      // entries each (the cap), so the inline entry alone prevents the reuse.
      val splitTxnSidecars = (2 to 5).map(txn(_)).grouped(2).map(txnSidecar(deltaLog, _)).toSeq
      val splitDmSidecars =
        (2 to 5).map(userDomain(_)).grouped(2).map(domainSidecar(deltaLog, _)).toSeq
      val fromSplit = writeIncrementalOnEditedBase(name) { base =>
        base.copy(
          inlineSetTransactions = Seq(txn(1)),
          inlineDomainMetadatas = base.inlineDomainMetadatas :+ userDomain(1),
          nonContentSidecars = splitTxnSidecars ++ splitDmSidecars)
      }
      assert(fromSplit.txns.isEmpty)
      assert(userDomains(fromSplit.domainMetadata).isEmpty)
      assert(sidecarPaths(fromSplit.sidecars)
        .intersect(sidecarPaths(splitTxnSidecars ++ splitDmSidecars) ++ oldPaths).isEmpty)
      assertSidecarLayout(name, txnSidecars(fromSplit), SidecarType.Type.Txn, 5)
      assertSidecarLayout(name, dmSidecars(fromSplit), SidecarType.Type.DomainMetadata, 5)
      assert(allTxns(name, fromSplit).toSet == (1 to 5).map(txn(_)).toSet)
      assert(AMTNonContentSidecarReader.readDomainMetadataSidecars(deltaLog, fromSplit.sidecars)
        .toSet == (1 to 5).map(userDomain(_)).toSet)
    }
  }

  test("reuse follows the current threshold and per-sidecar cap") {
    withSmallSidecarTable("amt_sidecar_reuse_confs") {
      val name = "amt_sidecar_reuse_confs"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)

      // 5 tagged txns are still above a threshold of 4: reused.
      sql(s"INSERT INTO $name VALUES (2)")
      withSQLConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD.key -> "4") {
        val cp = checkpoint(name, incremental = true)
        assert(txnSidecars(cp) == txnSidecars(full))
        assert(dmSidecars(cp) == dmSidecars(full))
      }

      // A threshold of 5 no longer covers 5 txns: the txn kind is recomputed and moves inline;
      // the domain metadata kind, still at its own threshold, is reused.
      sql(s"INSERT INTO $name VALUES (3)")
      withSQLConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD.key -> "5") {
        val cp = checkpoint(name, incremental = true)
        assert(txnSidecars(cp).isEmpty)
        assert(cp.txns.toSet == (1 to 5).map(txn(_)).toSet)
        assert(dmSidecars(cp) == dmSidecars(full))
      }

      // Spill the txns again, then lower the cap below the old tags of 2: both kinds are
      // recomputed into sidecars of 1.
      val respilled = checkpoint(name, incremental = false)
      assertSidecarLayout(name, txnSidecars(respilled), SidecarType.Type.Txn, expectedEntries = 5)
      sql(s"INSERT INTO $name VALUES (4)")
      withSQLConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR.key -> "1") {
        val cp = checkpoint(name, incremental = true)
        assert(sidecarPaths(cp.sidecars).intersect(sidecarPaths(respilled.sidecars)).isEmpty)
        assertSidecarLayout(name, txnSidecars(cp), SidecarType.Type.Txn, expectedEntries = 5,
          maxPerSidecar = 1)
        assertSidecarLayout(name, dmSidecars(cp), SidecarType.Type.DomainMetadata,
          expectedEntries = 4, maxPerSidecar = 1)
      }
      val (readTxns, readDms) = reconstructed(freshSnapshot(name))
      assert(readTxns == (1 to 5).map(txn(_)).toSet)
      assert(userDomains(readDms) == (1 to 4).map(userDomain(_)).toSet)
    }
  }

  test("a changed kind is read and a key duplicated across its sidecars fails the write") {
    withSmallSidecarTable("amt_sidecar_reuse_duplicate") {
      val name = "amt_sidecar_reuse_duplicate"
      commit(name, txns = (1 to 5).map(txn(_)))
      val full = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      // app-001 is in an old sidecar (version 1) and in one more tagged sidecar (version 9), so
      // the txn kind lives in tagged sidecars alone. The commit changes the txn kind, so the kind
      // is not reused: its sidecars are read and the duplicated key fails the write.
      val duplicateSidecar = txnSidecar(deltaLog, Seq(txn(1, version = 9L)))
      val logs = Log4jUsageLogger.track {
        val error = intercept[DeltaIllegalStateException] {
          writeIncrementalOnEditedBase(name, actionsToCommit = Seq(txn(6))) { base =>
            base.copy(nonContentSidecars = txnSidecars(full) :+ duplicateSidecar)
          }
        }
        checkDuplicateKeyError(error, SidecarType.Type.Txn, full.contentRoot.version)
      }
      assert(countRecords(logs, AMTUsageLogs.ALERT_NON_CONTENT_SIDECAR_DUPLICATE_KEY) == 1)
    }
  }

  test("a change only in the commit's own actions blocks the reuse of its kind") {
    withSmallSidecarTable("amt_sidecar_reuse_commit_actions") {
      val name = "amt_sidecar_reuse_commit_actions"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val full = checkpoint(name, incremental = false)
      // No window commit touches either kind: the new txn and the new spillable domain are in the
      // commit's own actions alone, and they must still make both kinds be read and rewritten.
      val written =
        writeIncrementalOnEditedBase(name, actionsToCommit = Seq(txn(6), userDomain(5)))(identity)
      assert(sidecarPaths(written.sidecars).intersect(sidecarPaths(full.sidecars)).isEmpty)
      assertSidecarLayout(name, txnSidecars(written), SidecarType.Type.Txn, expectedEntries = 6)
      assertSidecarLayout(name, dmSidecars(written), SidecarType.Type.DomainMetadata, 5)
      assert(allTxns(name, written).toSet == (1 to 6).map(txn(_)).toSet)
      assert(AMTNonContentSidecarReader.readDomainMetadataSidecars(
        deltaLogForName(name), written.sidecars).toSet == (1 to 5).map(userDomain(_)).toSet)
    }
  }

  test("a reused kind is referenced again without reading its sidecars") {
    withSmallSidecarTable("amt_sidecar_reuse_unread") {
      val name = "amt_sidecar_reuse_unread"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      // Tagged sidecars laid out as the full checkpoint's, deleted from storage before the
      // incremental write: a write that read a reused kind would fail on the missing files.
      val missingTxnSidecars = (1 to 5).map(txn(_)).grouped(2).map(txnSidecar(deltaLog, _)).toSeq
      val missingDmSidecars =
        (1 to 4).map(userDomain(_)).grouped(2).map(domainSidecar(deltaLog, _)).toSeq
      val sidecarDir = new File(FileNames.sidecarDirPath(deltaLog.logPath).toUri)
      (missingTxnSidecars ++ missingDmSidecars).foreach { sidecar =>
        assert(new File(sidecarDir, sidecar.path).delete(), s"could not delete ${sidecar.path}")
      }
      val written = writeIncrementalOnEditedBase(name) { base =>
        base.copy(nonContentSidecars = missingTxnSidecars ++ missingDmSidecars)
      }
      assert(txnSidecars(written) == missingTxnSidecars)
      assert(dmSidecars(written) == missingDmSidecars)
      assert(written.txns.isEmpty)
      assert(userDomains(written.domainMetadata).isEmpty)
    }
  }


  test("removing domains down to the threshold moves the kind back inline") {
    withSmallSidecarTable("amt_sidecar_shrink") {
      val name = "amt_sidecar_shrink"
      commit(name, txns = Nil, domains = (1 to 4).map(userDomain(_)))
      assert(dmSidecars(checkpoint(name, incremental = false)).nonEmpty)
      // The insert of withTestTable wrote the row tracking domain, which counts towards the
      // threshold: 3 user domains plus it are still above the threshold of 3.
      assert(alwaysInlineDomains(freshSnapshot(name)) == Set(rowTrackingDomain))
      commit(name, txns = Nil, domains = Seq(userDomain(4, removed = true)))
      val stillSpilled = checkpoint(name, incremental = true)
      assertSidecarLayout(name, dmSidecars(stillSpilled), SidecarType.Type.DomainMetadata, 3)
      assert(stillSpilled.domainMetadata.map(_.domain).toSet == Set(rowTrackingDomain))
      // 2 user domains plus the row tracking domain are at the threshold.
      commit(name, txns = Nil, domains = Seq(userDomain(3, removed = true)))
      val shrunk = checkpoint(name, incremental = true)
      assert(shrunk.sidecars.isEmpty)
      assert(userDomains(shrunk.domainMetadata) == (1 to 2).map(userDomain(_)).toSet)
      assert(shrunk.domainMetadata.size == smallThreshold)
      assert(userDomains(reconstructed(freshSnapshot(name))._2) ==
        (1 to 2).map(userDomain(_)).toSet)
    }
  }

  test("an incremental write that drops expired txns can move the txn kind back inline") {
    withSmallSidecarTable("amt_sidecar_txn_expiry") {
      val name = "amt_sidecar_txn_expiry"
      setTxnRetention(name)
      val now = System.currentTimeMillis()
      commit(name, txns = (1 to 4).map(txn(_, lastUpdated = Some(now))))
      assertSidecarLayout(name, txnSidecars(checkpoint(name, incremental = false)),
        SidecarType.Type.Txn, expectedEntries = 4)
      // Two txns are updated to a long-expired lastUpdated: 2 live txns <= threshold.
      commit(name, txns = (1 to 2).map(txn(_, version = 2L, lastUpdated = Some(0L))))
      val cp = checkpoint(name, incremental = true)
      assert(cp.sidecars.isEmpty)
      assert(cp.txns.toSet == (3 to 4).map(txn(_, lastUpdated = Some(now))).toSet)
      assert(freshSnapshot(name).setTransactions.toSet == cp.txns.toSet)
    }
  }

  test("time travel reads an older checkpoint's sidecars") {
    withSmallSidecarTable("amt_sidecar_old_version") {
      val name = "amt_sidecar_old_version"
      commit(name, txns = (1 to 4).map(txn(_)))
      val older = checkpoint(name, incremental = false)
      assert(txnSidecars(older).nonEmpty)
      val olderVersion = deltaLogForName(name).update().version
      commit(name, txns = (1 to 4).map(txn(_, version = 2L)))
      val newer = checkpoint(name, incremental = false)
      assert(sidecarPaths(newer.sidecars).intersect(sidecarPaths(older.sidecars)).isEmpty)

      val oldSnapshot = freshSnapshot(name, Some(olderVersion))
      assert(amtProvider(oldSnapshot).map(_.checkpointAction).contains(older))
      assert(reconstructed(oldSnapshot)._1 == (1 to 4).map(txn(_)).toSet)
      assert(reconstructed(freshSnapshot(name))._1 == (1 to 4).map(txn(_, version = 2L)).toSet)
    }
  }

  test("with the write switch off no AMT checkpoint writes non-content sidecars") {
    withConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED.key -> "false") {
      withTestTable("amt_sidecar_switch_off_none") {
        val name = "amt_sidecar_switch_off_none"
        // Well above the default thresholds of 100.
        val txns = (1 to 150).map(txn(_))
        val domains = (1 to 150).map(userDomain(_))
        commit(name, txns, domains)
        Seq(false, true).foreach { incremental =>
          val cp = checkpoint(name, incremental)
          assert(cp.sidecars.isEmpty, s"incremental = $incremental")
          assert(cp.txns.toSet == txns.toSet)
          assert(userDomains(cp.domainMetadata) == domains.toSet)
        }
      }
    }
  }

  test("turning the write switch off inlines existing sidecar entries") {
    withSmallSidecarTable("amt_sidecar_switch_off") {
      val name = "amt_sidecar_switch_off"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      assert(checkpoint(name, incremental = false).sidecars.nonEmpty)
      withConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED.key -> "false") {
        sql(s"INSERT INTO $name VALUES (2)")
        Seq(true, false).foreach { incremental =>
          val cp = checkpoint(name, incremental)
          assert(cp.sidecars.isEmpty, s"incremental = $incremental")
          assert(cp.txns.toSet == (1 to 5).map(txn(_)).toSet)
          assert(userDomains(cp.domainMetadata) == (1 to 4).map(userDomain(_)).toSet)
        }
      }
    }
  }

  test("full and incremental checkpoints at the same content agree") {
    withSmallSidecarTable("amt_sidecar_full_vs_incremental") {
      val name = "amt_sidecar_full_vs_incremental"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      commit(name, Seq(txn(6)), Seq(userDomain(5)))
      val incremental = checkpoint(name, incremental = true)
      val fromIncremental = reconstructed(freshSnapshot(name))
      val full = checkpoint(name, incremental = false)
      val fromFull = reconstructed(freshSnapshot(name))
      assert(fromIncremental == fromFull)
      Seq(incremental, full).foreach { cp =>
        assert(cp.txns.isEmpty)
        assertSidecarLayout(name, txnSidecars(cp), SidecarType.Type.Txn, expectedEntries = 6)
        assertSidecarLayout(name, dmSidecars(cp), SidecarType.Type.DomainMetadata, 5)
      }
      assert(incremental.domainMetadata.toSet == full.domainMetadata.toSet)
    }
  }

  /**
   * Commits an OPTIMIZE CHECKPOINT on `name` and returns the Checkpoint action it wrote and the
   * AMT write metrics logged in its commit stats.
   */
  private def checkpointWithMetrics(
      name: String,
      incremental: Boolean): (Checkpoint, SingleAMTWriteMetrics) = {
    val deltaLog = deltaLogForName(name)
    val commitVersion = deltaLog.update().version + 1
    val events = Log4jUsageLogger.track {
      commitCheckpoint(deltaLog, incremental)
    }
    val metrics = events
      .filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
        e.tags.get("opType").contains("delta.commit.stats"))
      .map(e => JsonUtils.fromJson[CommitStats](e.blob))
      .find(_.commitVersion == commitVersion)
      .flatMap(_.amtCommitStats)
      .map(_.lastAMTWriteMetrics)
      .getOrElse(fail(s"No AMT write metrics for v$commitVersion."))
    (checkpointAt(deltaLog, commitVersion).getOrElse(fail(s"No Checkpoint at v$commitVersion")),
      metrics)
  }

  test("write metrics count inline and sidecar entries") {
    withSmallSidecarTable("amt_sidecar_metrics") {
      val name = "amt_sidecar_metrics"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      Seq(false, true).foreach { incremental =>
        val (cp, metrics) = checkpointWithMetrics(name, incremental)
        val snapshot = freshSnapshot(name)
        assert(cp.txns.isEmpty && txnSidecars(cp).nonEmpty && dmSidecars(cp).nonEmpty)
        assert(metrics.numSetTransactions == 5L, s"incremental = $incremental")
        assert(metrics.numSetTransactions == snapshot.setTransactions.size)
        // Every live domain: the always-inline ones inline and the 4 user domains in sidecars.
        assert(metrics.numDomainMetadata == snapshot.domainMetadata.size)
        assert(metrics.numDomainMetadata == cp.domainMetadata.size + 4L)
      }
    }
  }

  test("a table with the preview AMT feature writes no non-content sidecars") {
    withConf(smallSidecarConfs: _*) {
      val name = "amt_sidecar_preview_feature"
      withTable(name) {
        createAMTTable(name, checkpointInterval = Int.MaxValue,
          amtFeature = AdaptiveMetadataPreviewTableFeature)
        sql(s"INSERT INTO $name VALUES (1)")
        val deltaLog = deltaLogForName(name)
        assert(deltaLog.update().protocol.isFeatureSupported(AdaptiveMetadataPreviewTableFeature))
        assert(spark.sessionState.conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED))
        // Both kinds are above their thresholds of 3, so an adaptiveMetadata-dev table would spill
        // them.
        val txns = (1 to 5).map(txn(_))
        val domains = (1 to 4).map(userDomain(_))
        commit(name, txns, domains)
        def assertAllInline(cp: Checkpoint, clue: String): Unit = {
          assert(cp.sidecars.isEmpty, clue)
          assert(cp.txns.toSet == txns.toSet, clue)
          assert(userDomains(cp.domainMetadata) == domains.toSet, clue)
        }
        // The full and the incremental writer of OPTIMIZE CHECKPOINT.
        Seq(false, true).foreach { incremental =>
          val (cp, metrics) = checkpointWithMetrics(name, incremental)
          assertAllInline(cp, s"incremental = $incremental")
          assert(metrics.numSetTransactions == txns.size)
          assert(metrics.numDomainMetadata == cp.domainMetadata.size)
        }
        // An AMT built inline on a content commit.
        withInline(sql(s"INSERT INTO $name VALUES (2)"))
        val inlineVersion = deltaLog.update().version
        assertAllInline(checkpointAt(deltaLog, inlineVersion)
          .getOrElse(fail(s"No Checkpoint at v$inlineVersion")), "inline")
        val sidecarDir = new File(FileNames.sidecarDirPath(deltaLog.logPath).toUri)
        assert(Option(sidecarDir.listFiles()).forall(_.isEmpty), "no sidecar file is written")
        val (readTxns, readDms) = reconstructed(freshSnapshot(name))
        assert(readTxns == txns.toSet)
        assert(userDomains(readDms) == domains.toSet)
      }
    }
  }

  /**
   * Asserts the non-content sidecar fields of `metrics`, that the logged size is the total size
   * of the sidecar files `cp` references, as found under `_delta_log/_sidecars/`, and that the
   * logged checkpoint size counts them as the effective size of the committed checkpoint does.
   */
  private def assertSidecarMetrics(
      name: String,
      cp: Checkpoint,
      metrics: SingleAMTWriteMetrics,
      txnWritten: Int,
      txnReused: Int,
      dmWritten: Int,
      dmReused: Int): Unit = {
    assert(metrics.numTxnSidecarsWritten == txnWritten)
    assert(metrics.numTxnSidecarsReused == txnReused)
    assert(metrics.numDomainMetadataSidecarsWritten == dmWritten)
    assert(metrics.numDomainMetadataSidecarsReused == dmReused)
    val sidecarDir = new File(FileNames.sidecarDirPath(deltaLogForName(name).logPath).toUri)
    val sizeOnDisk = cp.sidecars.map(sidecar => new File(sidecarDir, sidecar.path).length()).sum
    assert(metrics.nonContentSidecarSizeInBytes == sizeOnDisk)
    assert(metrics.nonContentSidecarSizeInBytes == cp.sidecars.map(_.sizeInBytes).sum)
    assert((metrics.nonContentSidecarSizeInBytes > 0L) == cp.sidecars.nonEmpty)
    val provider = amtProvider(deltaLogForName(name).update())
      .getOrElse(fail("expected an AMT checkpoint provider"))
    assert(provider.checkpointAction.version == cp.version)
    assert(metrics.checkpointSizeInBytes == provider.effectiveCheckpointSizeInBytes())
    assert(metrics.checkpointSizeInBytes > metrics.nonContentSidecarSizeInBytes)
  }

  test("write metrics report the sidecars written and reused per kind") {
    withSmallSidecarTable("amt_sidecar_metrics_written_reused") {
      val name = "amt_sidecar_metrics_written_reused"
      // 5 txns -> sidecars of 2, 2 and 1; 4 user domains plus the always-inline row tracking
      // domain are above the threshold, so the 4 user domains -> sidecars of 2 and 2.
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val (full, fullMetrics) = checkpointWithMetrics(name, incremental = false)
      assertSidecarMetrics(name, full, fullMetrics,
        txnWritten = 3, txnReused = 0, dmWritten = 2, dmReused = 0)

      // Only data changes: an incremental write reuses both kinds and writes no sidecar.
      sql(s"INSERT INTO $name VALUES (2)")
      val (dataOnly, dataOnlyMetrics) = checkpointWithMetrics(name, incremental = true)
      assert(dataOnly.sidecars == full.sidecars)
      assertSidecarMetrics(name, dataOnly, dataOnlyMetrics,
        txnWritten = 0, txnReused = 3, dmWritten = 0, dmReused = 2)
      assert(dataOnlyMetrics.nonContentSidecarSizeInBytes ==
        fullMetrics.nonContentSidecarSizeInBytes)

      // A new txn: 6 txns -> 3 new txn sidecars of 2; the domain metadata kind is reused.
      commit(name, txns = Seq(txn(6)))
      val (txnChanged, txnChangedMetrics) = checkpointWithMetrics(name, incremental = true)
      assert(dmSidecars(txnChanged) == dmSidecars(full))
      assertSidecarMetrics(name, txnChanged, txnChangedMetrics,
        txnWritten = 3, txnReused = 0, dmWritten = 0, dmReused = 2)

      // A full rewrite never reuses.
      val (rewritten, rewrittenMetrics) = checkpointWithMetrics(name, incremental = false)
      assertSidecarMetrics(name, rewritten, rewrittenMetrics,
        txnWritten = 3, txnReused = 0, dmWritten = 2, dmReused = 0)
    }
  }

  test("write metrics report no sidecars when every entry stays inline") {
    withSmallSidecarTable("amt_sidecar_metrics_inline") {
      val name = "amt_sidecar_metrics_inline"
      // The insert of withTestTable wrote the row tracking domain, which counts towards the
      // domain metadata threshold, so the user domains fill the threshold minus one. Both kinds
      // are then exactly at the threshold of 3 and stay inline.
      assert(alwaysInlineDomains(freshSnapshot(name)) == Set(rowTrackingDomain))
      commit(name, (1 to smallThreshold).map(txn(_)), (1 until smallThreshold).map(userDomain(_)))
      Seq(false, true).foreach { incremental =>
        val (cp, metrics) = checkpointWithMetrics(name, incremental)
        assert(cp.sidecars.isEmpty, s"incremental = $incremental")
        assertSidecarMetrics(name, cp, metrics,
          txnWritten = 0, txnReused = 0, dmWritten = 0, dmReused = 0)
        assert(metrics.numSetTransactions == smallThreshold.toLong)
        assert(cp.domainMetadata.size == smallThreshold)
      }

      // Above the threshold (5 txns; 4 user domains plus the row tracking domain) but with the
      // write switch off, everything also stays inline.
      commit(name, (4 to 5).map(txn(_)),
        (smallThreshold to smallThreshold + 1).map(userDomain(_)))
      withSQLConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED.key -> "false") {
        Seq(false, true).foreach { incremental =>
          val (cp, metrics) = checkpointWithMetrics(name, incremental)
          assert(cp.sidecars.isEmpty, s"incremental = $incremental")
          assertSidecarMetrics(name, cp, metrics,
            txnWritten = 0, txnReused = 0, dmWritten = 0, dmReused = 0)
          assert(metrics.numSetTransactions == 5L)
          assert(userDomains(cp.domainMetadata) == (1 to 4).map(userDomain(_)).toSet)
          assert(cp.domainMetadata.size == 5)
        }
      }
    }
  }

  test("write metrics count the old sidecars without a count tag per kind") {
    withSmallSidecarTable("amt_sidecar_metrics_untagged") {
      val name = "amt_sidecar_metrics_untagged"
      // 5 txns -> txn sidecars of 2, 2 and 1; the 4 user domains -> domain metadata sidecars of 2
      // and 2. The writer tags every sidecar it writes.
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val (full, fullMetrics) = checkpointWithMetrics(name, incremental = false)
      assert(fullMetrics.numTxnSidecarsWithoutCountTag == 0)
      assert(fullMetrics.numDomainMetadataSidecarsWithoutCountTag == 0)
      val deltaLog = deltaLogForName(name)

      // An incremental write on the tagged sidecars counts none and reuses both kinds.
      sql(s"INSERT INTO $name VALUES (2)")
      val (tagged, taggedMetrics) = checkpointWithMetrics(name, incremental = true)
      assert(tagged.sidecars == full.sidecars)
      assert(taggedMetrics.numTxnSidecarsWithoutCountTag == 0)
      assert(taggedMetrics.numDomainMetadataSidecarsWithoutCountTag == 0)

      // 3 untagged txn sidecars: the txn kind is written afresh into 3 sidecars, and the tagged
      // domain metadata sidecars are reused.
      val untaggedTxnSidecars = (1 to 5).map(txn(_)).grouped(2).map { chunk =>
        writeSidecar(deltaLog, SidecarType.Type.Txn, chunk.map(t => SingleAction(txn = t)))(
          numEntriesTag = None)
      }.toSeq
      val untaggedTxnMetrics = writeIncrementalResultOnEditedBase(name) { base =>
        base.copy(nonContentSidecars = untaggedTxnSidecars ++ dmSidecars(full))
      }.amtWriteMetrics
      assert(untaggedTxnMetrics.numTxnSidecarsWithoutCountTag == 3)
      assert(untaggedTxnMetrics.numDomainMetadataSidecarsWithoutCountTag == 0)
      assert(untaggedTxnMetrics.numTxnSidecarsWritten == 3)
      assert(untaggedTxnMetrics.numTxnSidecarsReused == 0)
      assert(untaggedTxnMetrics.numDomainMetadataSidecarsWritten == 0)
      assert(untaggedTxnMetrics.numDomainMetadataSidecarsReused == 2)

      // One of the 2 domain metadata sidecars untagged: the domain metadata kind is written afresh
      // into 2 sidecars, and the tagged txn sidecars are reused.
      val partlyTaggedDmSidecars = Seq(
        domainSidecar(deltaLog, (1 to 2).map(userDomain(_))),
        writeSidecar(deltaLog, SidecarType.Type.DomainMetadata,
          (3 to 4).map(d => SingleAction(domainMetadata = userDomain(d))))(numEntriesTag = None))
      val untaggedDmMetrics = writeIncrementalResultOnEditedBase(name) { base =>
        base.copy(nonContentSidecars = txnSidecars(full) ++ partlyTaggedDmSidecars)
      }.amtWriteMetrics
      assert(untaggedDmMetrics.numTxnSidecarsWithoutCountTag == 0)
      assert(untaggedDmMetrics.numDomainMetadataSidecarsWithoutCountTag == 1)
      assert(untaggedDmMetrics.numTxnSidecarsWritten == 0)
      assert(untaggedDmMetrics.numTxnSidecarsReused == 3)
      assert(untaggedDmMetrics.numDomainMetadataSidecarsWritten == 2)
      assert(untaggedDmMetrics.numDomainMetadataSidecarsReused == 0)
    }
  }

  /**
   * Asserts the inline and sidecar counts of `metrics`, and that they match the Checkpoint action
   * `cp` the write committed.
   */
  private def assertInlineAndSidecarCounts(
      cp: Checkpoint,
      metrics: SingleAMTWriteMetrics,
      inlineTxns: Long,
      txnSidecarCount: Int,
      alwaysInlineDms: Long,
      inlineOtherDms: Long,
      dmSidecarCount: Int): Unit = {
    assert(metrics.numInlineSetTransactions == inlineTxns)
    assert(metrics.numSetTransactionSidecars == txnSidecarCount)
    assert(metrics.numAlwaysInlineDomainMetadata == alwaysInlineDms)
    assert(metrics.numInlineOtherDomainMetadata == inlineOtherDms)
    assert(metrics.numDomainMetadataSidecars == dmSidecarCount)
    assert(cp.txns.size == inlineTxns)
    assert(txnSidecars(cp).size == txnSidecarCount)
    assert(cp.domainMetadata.count(dm =>
      AMTNonContentSidecars.isAlwaysInlineDomain(dm.domain)) == alwaysInlineDms)
    assert(cp.domainMetadata.size == alwaysInlineDms + inlineOtherDms)
    assert(dmSidecars(cp).size == dmSidecarCount)
    // A referenced sidecar is either written or reused by the write.
    assert(metrics.numSetTransactionSidecars ==
      metrics.numTxnSidecarsWritten + metrics.numTxnSidecarsReused)
    assert(metrics.numDomainMetadataSidecars ==
      metrics.numDomainMetadataSidecarsWritten + metrics.numDomainMetadataSidecarsReused)
  }

  test("write metrics report the inline entries and the sidecars referenced per kind") {
    withSmallSidecarTable("amt_sidecar_metrics_counts") {
      val name = "amt_sidecar_metrics_counts"
      // The insert of withTestTable wrote the row tracking domain, the only always-inline domain.
      assert(alwaysInlineDomains(freshSnapshot(name)) == Set(rowTrackingDomain))
      // 3 txns, and 2 user domains plus the row tracking domain: both kinds are exactly at the
      // threshold of 3 and stay inline.
      commit(name, (1 to 3).map(txn(_)), (1 to 2).map(userDomain(_)))
      Seq(false, true).foreach { incremental =>
        val (cp, metrics) = checkpointWithMetrics(name, incremental)
        assertInlineAndSidecarCounts(cp, metrics, inlineTxns = 3, txnSidecarCount = 0,
          alwaysInlineDms = 1, inlineOtherDms = 2, dmSidecarCount = 0)
      }

      // 5 txns -> txn sidecars of 2, 2 and 1; 4 user domains plus the row tracking domain are
      // above the threshold, so the 4 user domains -> sidecars of 2 and 2, and the row tracking
      // domain stays inline.
      commit(name, (4 to 5).map(txn(_)), (3 to 4).map(userDomain(_)))
      val (full, fullMetrics) = checkpointWithMetrics(name, incremental = false)
      assertInlineAndSidecarCounts(full, fullMetrics, inlineTxns = 0, txnSidecarCount = 3,
        alwaysInlineDms = 1, inlineOtherDms = 0, dmSidecarCount = 2)

      // Only data changes: the incremental write reuses the sidecars of both kinds, which count
      // as referenced too.
      sql(s"INSERT INTO $name VALUES (2)")
      val (reused, reusedMetrics) = checkpointWithMetrics(name, incremental = true)
      assert(reused.sidecars == full.sidecars)
      assert(reusedMetrics.numTxnSidecarsReused == 3)
      assert(reusedMetrics.numDomainMetadataSidecarsReused == 2)
      assertInlineAndSidecarCounts(reused, reusedMetrics, inlineTxns = 0, txnSidecarCount = 3,
        alwaysInlineDms = 1, inlineOtherDms = 0, dmSidecarCount = 2)

      // With the write switch off, every entry stays inline.
      withSQLConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED.key -> "false") {
        Seq(false, true).foreach { incremental =>
          val (cp, metrics) = checkpointWithMetrics(name, incremental)
          assertInlineAndSidecarCounts(cp, metrics, inlineTxns = 5, txnSidecarCount = 0,
            alwaysInlineDms = 1, inlineOtherDms = 4, dmSidecarCount = 0)
        }
      }
    }
  }


  // ---- Real default boundaries. ----

  test("at the default thresholds 100 entries stay inline and 101 spill") {
    val defaultThreshold = 100
    withTestTable("amt_sidecar_default_threshold") {
      val name = "amt_sidecar_default_threshold"
      // The insert of withTestTable wrote the row tracking domain, which counts towards the
      // domain metadata threshold, so 99 user domains bring the table to 100 domains.
      assert(alwaysInlineDomains(freshSnapshot(name)) == Set(rowTrackingDomain))
      val numUserDomainsAtThreshold = defaultThreshold - 1
      commit(name, (1 to defaultThreshold).map(txn(_)),
        (1 to numUserDomainsAtThreshold).map(userDomain(_)))
      val atThreshold = checkpoint(name, incremental = false)
      assert(atThreshold.sidecars.isEmpty)
      assert(atThreshold.txns.size == defaultThreshold)
      assert(userDomains(atThreshold.domainMetadata).size == numUserDomainsAtThreshold)
      assert(atThreshold.domainMetadata.size == defaultThreshold)

      commit(name, Seq(txn(defaultThreshold + 1)), Seq(userDomain(numUserDomainsAtThreshold + 1)))
      Seq(true, false).foreach { incremental =>
        val above = checkpoint(name, incremental)
        assert(above.txns.isEmpty, s"incremental = $incremental")
        assert(above.domainMetadata.map(_.domain).toSet == Set(rowTrackingDomain))
        assertSidecarLayout(name, txnSidecars(above), SidecarType.Type.Txn,
          expectedEntries = defaultThreshold + 1, maxPerSidecar = 50000)
        assertSidecarLayout(name, dmSidecars(above), SidecarType.Type.DomainMetadata,
          expectedEntries = numUserDomainsAtThreshold + 1, maxPerSidecar = 50000)
      }
    }
  }

  test("the writer keeps everything inline for the preview AMT feature, writes no sidecar " +
      "and rejects reuse") {
    withConf(smallSidecarConfs: _*) {
      val name = "amt_sidecar_writer_preview_feature"
      withTable(name) {
        createAMTTable(name, checkpointInterval = Int.MaxValue,
          amtFeature = AdaptiveMetadataPreviewTableFeature)
        sql(s"INSERT INTO $name VALUES (1)")
        val deltaLog = deltaLogForName(name)
        val protocol = deltaLog.update().protocol
        assert(protocol.isFeatureSupported(AdaptiveMetadataPreviewTableFeature))
        assert(spark.sessionState.conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED))
        // Both kinds are above their thresholds of 3, so an adaptiveMetadata-dev table would spill
        // them.
        val txns = (1 to 5).map(txn(_))
        val domains = (1 to 4).map(userDomain(_))
        def write(reusePlan: AMTNonContentSidecarReusePlan): AMTNonContentWriteResult =
          AMTNonContentSidecarWriter.writeSidecarsIfNeeded(
            spark = spark,
            deltaLog = deltaLog,
            protocol = protocol,
            writeVersion = 1L,
            txns = txns,
            domainMetadata = domains,
            reusePlan = reusePlan)
        assert(write(AMTNonContentSidecarReusePlan.none) ==
          AMTNonContentWriteResult.allInline(txns, domains))
        // writesAnySidecar applies the same protocol gate as writeSidecarsIfNeeded.
        assert(!AMTNonContentSidecarWriter.writesAnySidecar(
          spark, protocol, txns, domains, AMTNonContentSidecarReusePlan.none))
        // A reused kind is not read, so keeping everything inline would drop its entries.
        val error = intercept[SparkException] {
          write(AMTNonContentSidecarReusePlan(
            reusedTxnSidecars = Some(Seq.empty), reusedDomainMetadataSidecars = None))
        }
        checkError(
          exception = error,
          condition = "INTERNAL_ERROR",
          sqlState = "XX000",
          parameters = Map("message" -> ("Non-content sidecars can be reused only on tables " +
            "with the adaptiveMetadata-dev feature.")))
      }
    }
  }

  test("at the default cap 50000 entries fit one sidecar and 50001 need two") {
    val defaultCap = 50000
    withTestTable("amt_sidecar_default_cap") {
      val deltaLog = deltaLogForName("amt_sidecar_default_cap")
      def write(numTxns: Int): AMTNonContentWriteResult =
        AMTNonContentSidecarWriter.writeSidecarsIfNeeded(
          spark = spark,
          deltaLog = deltaLog,
          protocol = deltaLog.update().protocol,
          writeVersion = 1L,
          txns = (1 to numTxns).map(i => SetTransaction(f"app-$i%06d", 1L, None)),
          domainMetadata = Nil)
      val atCap = write(defaultCap)
      assert(atCap.inlineTxns.isEmpty)
      assert(atCap.sidecars.flatMap(AMTNonContentSidecars.numEntries) == Seq(defaultCap.toLong))
      assert(atCap.numSetTransactions == defaultCap)
      val aboveCap = write(defaultCap + 1)
      assert(aboveCap.sidecars.flatMap(AMTNonContentSidecars.numEntries) ==
        Seq(defaultCap.toLong, 1L))
      assert(aboveCap.numSetTransactions == defaultCap + 1)
      // The first sidecar holds the smallest keys.
      val firstKeys = AMTNonContentSidecarReader
        .readTxnSidecars(deltaLog, aboveCap.sidecars.take(1)).map(_.appId)
      assert(firstKeys.max < "app-050001")
    }
  }

  test("always-inline domains count towards the default domain metadata threshold 100") {
    val defaultThreshold = 100
    withTestTable("amt_sidecar_default_dm_threshold") {
      val deltaLog = deltaLogForName("amt_sidecar_default_dm_threshold")
      // `delta.` domains are system domains, which always stay inline.
      def alwaysInlineDomain(i: Int): DomainMetadata =
        DomainMetadata(domain = f"delta.system$i%03d", configuration = "{}", removed = false)
      def write(numAlwaysInline: Int, numSpillable: Int): AMTNonContentWriteResult =
        AMTNonContentSidecarWriter.writeSidecarsIfNeeded(
          spark = spark,
          deltaLog = deltaLog,
          protocol = deltaLog.update().protocol,
          writeVersion = 1L,
          txns = Nil,
          domainMetadata = (1 to numAlwaysInline).map(alwaysInlineDomain) ++
            (1 to numSpillable).map(userDomain(_)))
      // Checks the write result for `numAlwaysInline` always-inline and `numSpillable` spillable
      // domains: either every domain stays inline, or only the always-inline ones do and one
      // sidecar carries every spillable domain.
      def check(numAlwaysInline: Int, numSpillable: Int, expectSpill: Boolean): Unit = {
        val clue = s"$numAlwaysInline always-inline, $numSpillable spillable"
        val result = write(numAlwaysInline, numSpillable)
        val spillable = (1 to numSpillable).map(userDomain(_))
        assert(result.numDomainMetadata == numAlwaysInline + numSpillable, clue)
        if (expectSpill) {
          assert(result.inlineDomainMetadata.map(_.domain).toSet ==
            (1 to numAlwaysInline).map(alwaysInlineDomain(_).domain).toSet, clue)
          assert(result.sidecars.flatMap(AMTNonContentSidecars.numEntries) ==
            Seq(numSpillable.toLong), clue)
          assert(AMTNonContentSidecarReader.readDomainMetadataSidecars(deltaLog, result.sidecars)
            .toSet == spillable.toSet, clue)
        } else {
          assert(result.sidecars.isEmpty, clue)
          assert(result.inlineDomainMetadata.size == numAlwaysInline + numSpillable, clue)
        }
      }
      // No always-inline domain: the plain threshold on the spillable domains.
      check(numAlwaysInline = 0, numSpillable = defaultThreshold, expectSpill = false)
      check(numAlwaysInline = 0, numSpillable = defaultThreshold + 1, expectSpill = true)
      // 90 always-inline domains leave room for 10 spillable domains inline.
      check(numAlwaysInline = 90, numSpillable = 10, expectSpill = false)
      check(numAlwaysInline = 90, numSpillable = 11, expectSpill = true)
      // 110 always-inline domains leave room for none, and never spill themselves.
      check(numAlwaysInline = 110, numSpillable = 0, expectSpill = false)
      check(numAlwaysInline = 110, numSpillable = 1, expectSpill = true)
    }
  }


  // ---- Parallel write of the non-content sidecars. ----

  private def parallelWrite(enabled: Boolean): (String, String) =
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_PARALLEL_WRITE_ENABLED.key -> enabled.toString

  /**
   * What a checkpoint holds apart from the random names of its files: the content root's version
   * and shape, the inline entries, and the type and count tag of each sidecar in order.
   */
  private case class CheckpointLayout(
      contentRoot: (Long, Option[Boolean], Option[Long], Option[Long]),
      txns: Set[SetTransaction],
      domainMetadata: Set[DomainMetadata],
      sidecars: Seq[(Option[String], Option[Long])])

  private def layoutOf(cp: Checkpoint): CheckpointLayout = CheckpointLayout(
    contentRoot = (cp.contentRoot.version, cp.contentRoot.isIncremental,
      cp.contentRoot.numLeaves, cp.contentRoot.numRootEntries),
    txns = cp.txns.toSet,
    domainMetadata = cp.domainMetadata.toSet,
    sidecars =
      cp.sidecars.map(sidecar => (sidecar.`type`, AMTNonContentSidecars.numEntries(sidecar))))

  test("the parallel and the sequential sidecar write give the same checkpoints") {
    // The same commits and checkpoints on one table per mode; returns the layout of each
    // checkpoint and the state a fresh snapshot reads after it.
    def run(
        parallel: Boolean): Seq[(CheckpointLayout, (Set[SetTransaction], Set[DomainMetadata]))] = {
      val name = s"amt_sidecar_parallel_same_$parallel"
      var checkpoints = Seq.empty[(CheckpointLayout, (Set[SetTransaction], Set[DomainMetadata]))]
      withConf(parallelWrite(parallel)) {
        withSmallSidecarTable(name) {
          def checkpointAndState(incremental: Boolean) = {
            val cp = checkpoint(name, incremental)
            (layoutOf(cp), reconstructed(freshSnapshot(name)))
          }
          commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
          // Writes both kinds.
          val bothWritten = checkpointAndState(incremental = false)
          commit(name, Seq(txn(6)))
          // Rewrites the txn kind and reuses the domain metadata kind.
          val txnRewritten = checkpointAndState(incremental = true)
          commit(name, Nil, Seq(userDomain(5)))
          // Reuses the txn kind and rewrites the domain metadata kind.
          val domainMetadataRewritten = checkpointAndState(incremental = true)
          checkpoints = Seq(bothWritten, txnRewritten, domainMetadataRewritten)
        }
      }
      checkpoints
    }
    val parallel = run(parallel = true)
    val sequential = run(parallel = false)
    assert(parallel == sequential)
    // Each checkpoint references sidecars of both kinds.
    parallel.foreach { case (layout, _) =>
      assert(layout.sidecars.flatMap(_._1).toSet ==
        Set(SidecarType.Type.Txn, SidecarType.Type.DomainMetadata))
    }
  }

  test("write metrics log the sidecar write time") {
    Seq(true, false).foreach { parallel =>
      val name = s"amt_sidecar_parallel_metrics_$parallel"
      withConf(parallelWrite(parallel)) {
        withSmallSidecarTable(name) {
          commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
          val (full, fullMetrics) = checkpointWithMetrics(name, incremental = false)
          commit(name, Seq(txn(6)))
          val (incremental, incrementalMetrics) = checkpointWithMetrics(name, incremental = true)
          // Both writes ran a sidecar write job, which takes more than a millisecond.
          Seq(full -> fullMetrics, incremental -> incrementalMetrics).foreach { case (cp, m) =>
            val clue = s"parallel = $parallel, incremental = ${m.incremental}"
            assert(m.numTxnSidecarsWritten > 0, clue)
            assert(cp.sidecars.nonEmpty, clue)
            assert(m.sidecarWriteDurationMs > 0L, clue)
          }
        }
      }
    }
  }

  // ---- Parallel read of the old non-content sidecars by incremental writes. ----

  private def parallelRead(enabled: Boolean): (String, String) =
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_PARALLEL_READ_ENABLED.key -> enabled.toString

  test("the parallel and the sequential old sidecar read give the same checkpoints") {
    // The same commits and checkpoints on one table per mode; returns the layout of each
    // incremental checkpoint and the state a fresh snapshot reads after it.
    def run(
        parallel: Boolean): Seq[(CheckpointLayout, (Set[SetTransaction], Set[DomainMetadata]))] = {
      val name = s"amt_sidecar_parallel_read_same_$parallel"
      var checkpoints = Seq.empty[(CheckpointLayout, (Set[SetTransaction], Set[DomainMetadata]))]
      withConf(parallelRead(parallel)) {
        withSmallSidecarTable(name) {
          def checkpointAndState() = {
            val cp = checkpoint(name, incremental = true)
            (layoutOf(cp), reconstructed(freshSnapshot(name)))
          }
          commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
          checkpoint(name, incremental = false)
          commit(name, Seq(txn(6)))
          // Reads and rewrites the txn kind and reuses the domain metadata kind.
          val txnRead = checkpointAndState()
          commit(name, Nil, Seq(userDomain(5)))
          // Reuses the txn kind and reads and rewrites the domain metadata kind.
          val domainMetadataRead = checkpointAndState()
          commit(name, Seq(txn(7)), Seq(userDomain(6)))
          // Reads and rewrites both kinds.
          val bothRead = checkpointAndState()
          checkpoints = Seq(txnRead, domainMetadataRead, bothRead)
        }
      }
      checkpoints
    }
    val parallel = run(parallel = true)
    val sequential = run(parallel = false)
    assert(parallel == sequential)
    assert(parallel.map(_._2._1) == Seq(1 to 6, 1 to 6, 1 to 7).map(_.map(txn(_)).toSet))
    assert(parallel.map { case (_, (_, dms)) => userDomains(dms) } ==
      Seq(1 to 4, 1 to 5, 1 to 6).map(_.map(userDomain(_)).toSet))
  }


  // ---- CLONE and feature drop. ----

  test("SHALLOW CLONE never references the source's sidecars") {
    withSmallSidecarTable("amt_sidecar_shallow_source") {
      val source = "amt_sidecar_shallow_source"
      val target = "amt_sidecar_shallow_target"
      commit(source, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      val sourceCheckpoint = checkpoint(source, incremental = false)
      assert(sourceCheckpoint.sidecars.nonEmpty)
      withTable(target) {
        sql(s"CREATE TABLE $target SHALLOW CLONE $source")
        // The checkpoints the CLONE wrote, checked before a forced rewrite can replace them.
        assert(cloneCommitCheckpoints(target).forall(_.sidecars.isEmpty))
        val targetCheckpoint = checkpoint(target, incremental = false)
        // A shallow clone copies neither txns nor user domains, so the target has no sidecar.
        assert(targetCheckpoint.sidecars.isEmpty)
        assert(targetCheckpoint.txns.isEmpty)
        assert(userDomains(targetCheckpoint.domainMetadata).isEmpty)
      }
    }
  }

  test("dropping the AMT feature with sidecars keeps every txn and domain") {
    withSmallSidecarTable("amt_sidecar_drop_feature") {
      val name = "amt_sidecar_drop_feature"
      val txns = (1 to 5).map(txn(_))
      val domains = (1 to 4).map(userDomain(_))
      commit(name, txns, domains)
      val cp = checkpoint(name, incremental = false)
      assert(txnSidecars(cp).nonEmpty && dmSidecars(cp).nonEmpty)

      val feature = amtTableFeature
      sql(s"ALTER TABLE $name DROP FEATURE '${feature.name}'")

      val snapshot = freshSnapshot(name)
      assert(!snapshot.protocol.isFeatureSupported(feature))
      val (readTxns, readDms) = reconstructed(snapshot)
      assert(readTxns == txns.toSet)
      assert(userDomains(readDms) == domains.toSet)
      checkAnswer(sql(s"SELECT * FROM $name"), Seq(Row(1)))
    }
  }


  // ---- Read path, on hand-built sidecars. ----

  test("snapshot state unions inline entries and sidecar entries") {
    withTestTable("amt_sidecar_union") {
      val name = "amt_sidecar_union"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val original = deltaLog.update()
      val edited = withEditedCheckpoint(original)(spilled(deltaLog, _))

      val editedCheckpoint = amtProvider(edited).get.checkpointAction
      assert(editedCheckpoint.txns.isEmpty)
      assert(userDomains(editedCheckpoint.domainMetadata).isEmpty)
      assert(AMTNonContentSidecars.sidecarsOfType(editedCheckpoint, SidecarType.Type.Txn).size == 3)
      assert(AMTNonContentSidecars.sidecarsOfType(
        editedCheckpoint, SidecarType.Type.DomainMetadata).size == 1)
      assert(edited.setTransactions.toSet == (1 to 5).map(txn(_)).toSet)
      assert(userDomains(edited.domainMetadata) == (1 to 4).map(userDomain(_)).toSet)
      assertSameNonContentState(edited, original)
      assert(edited.allFiles.collect().map(_.path).toSet ==
        original.allFiles.collect().map(_.path).toSet)
    }
  }

  test("commits after a checkpoint with sidecars replay over the sidecar entries") {
    withTestTable("amt_sidecar_time_travel") {
      val name = "amt_sidecar_time_travel"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val checkpointCommitVersion = deltaLog.update().version
      // Update a txn and remove a domain that the sidecars carry, and add new entries.
      commit(name, Seq(txn(2, version = 2L), txn(6)), Seq(userDomain(4, removed = true)))
      commit(name, Seq(txn(7)), Seq(userDomain(5)))
      val latest = deltaLog.update()
      // Every version from the checkpoint on is served from the same checkpoint and its sidecars.
      (checkpointCommitVersion to latest.version).foreach { version =>
        val original = deltaLog.getSnapshotAt(version)
        assertSameNonContentState(withEditedCheckpoint(original)(spilled(deltaLog, _)), original)
      }
      val edited = withEditedCheckpoint(latest)(spilled(deltaLog, _))
      assert(edited.setTransactions.toSet ==
        ((1 to 7).filterNot(_ == 2).map(txn(_)) :+ txn(2, version = 2L)).toSet)
      assert(userDomains(edited.domainMetadata) ==
        ((1 to 3) :+ 5).map(userDomain(_)).toSet)
    }
  }

  test("a kind split across inline entries and sidecars is read in full") {
    withTestTable("amt_sidecar_split_kind") {
      val name = "amt_sidecar_split_kind"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val original = deltaLog.update()
      val edited = withEditedCheckpoint(original) { cp =>
        val (inlineTxns, sidecarTxns) = cp.txns.sortBy(_.appId).splitAt(2)
        val (inlineDomains, sidecarDomains) = cp.domainMetadata.partition { dm =>
          !isUserDomain(dm.domain) || dm.domain == "user.domain001"
        }
        rebuilt(cp, txns = inlineTxns, domainMetadata = inlineDomains, sidecars = Seq(
          txnSidecar(deltaLog, sidecarTxns), domainSidecar(deltaLog, sidecarDomains)))
      }
      assertSameNonContentState(edited, original)
    }
  }

  test("a sidecar without the count tag is read") {
    withTestTable("amt_sidecar_untagged") {
      val name = "amt_sidecar_untagged"
      commit(name, txns = (1 to 5).map(txn(_)))
      val cp = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val untagged = writeSidecar(
        deltaLog, SidecarType.Type.Txn, (1 to 5).map(i => SingleAction(txn = txn(i))))(None)
      assert(AMTNonContentSidecars.numEntries(untagged).isEmpty)
      val withUntagged = rebuilt(cp, txns = Nil, cp.domainMetadata, Seq(untagged))
      assert(loadTxns(deltaLog, withUntagged).toSet == (1 to 5).map(txn(_)).toSet)
      assert(AMTNonContentSidecarReader.readTxnSidecars(deltaLog, withUntagged.sidecars).toSet ==
        (1 to 5).map(txn(_)).toSet)
    }
  }

  test("only the column of the sidecar type is read") {
    withTestTable("amt_sidecar_foreign_columns") {
      val name = "amt_sidecar_foreign_columns"
      commit(name, txns = (1 to 3).map(txn(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val original = deltaLog.update()
      // A txn sidecar from another writer whose rows also carry a populated add column.
      val foreignAdd = AddFile(
        path = "foreign.parquet",
        partitionValues = Map.empty,
        size = 1L,
        modificationTime = 1L,
        dataChange = true)
      val foreign = writeSidecar(deltaLog, SidecarType.Type.Txn,
        (1 to 3).map(i => SingleAction(txn = txn(i), add = foreignAdd)))()
      val edited = withEditedCheckpoint(original) { cp =>
        rebuilt(cp, txns = Nil, cp.domainMetadata, Seq(foreign))
      }
      assert(edited.setTransactions.toSet == (1 to 3).map(txn(_)).toSet)
      assert(edited.allFiles.collect().map(_.path).toSet ==
        original.allFiles.collect().map(_.path).toSet)
      assert(!edited.allFiles.collect().exists(_.path.contains("foreign.parquet")))
      val sidecarActions = AMTNonContentSidecarReader
        .loadSidecarActions(deltaLog, amtProvider(edited).get.checkpointAction)
        .getOrElse(fail("expected sidecar actions"))
        .collect()
      assert(sidecarActions.map(_.txn).toSet == (1 to 3).map(txn(_)).toSet)
      assert(sidecarActions.forall(_.add == null), "the add column of the sidecar is not read")
    }
  }

  test("a row that does not match its sidecar type fails the read") {
    withTestTable("amt_sidecar_wrong_type") {
      val name = "amt_sidecar_wrong_type"
      commit(name, txns = (1 to 3).map(txn(_)))
      val cp = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      // A txn sidecar holding a domain metadata row.
      val wrongType = writeSidecar(deltaLog, SidecarType.Type.Txn,
        Seq(SingleAction(txn = txn(1)), SingleAction(domainMetadata = userDomain(1))))()
      val error = intercept[Exception] {
        loadTxns(deltaLog, rebuilt(cp, Nil, cp.domainMetadata, Seq(wrongType)))
      }
      assert(allMessages(error).contains(
        "AMT non-content sidecar of type txn holds a row without a txn action."), error)
    }
  }

  test("the effective checkpoint size counts the non-content sidecars") {
    withTestTable("amt_sidecar_checkpoint_size") {
      val name = "amt_sidecar_checkpoint_size"
      commit(name, (1 to 5).map(txn(_)), (1 to 4).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val original = deltaLog.update()
      val originalProvider = amtProvider(original).getOrElse(fail("expected an AMT provider"))
      assert(originalProvider.checkpointAction.sidecars.isEmpty)
      val edited = withEditedCheckpoint(original)(spilled(deltaLog, _))
      val editedProvider = amtProvider(edited).getOrElse(fail("expected an AMT provider"))
      val sidecars = editedProvider.checkpointAction.sidecars
      // Three txn sidecars of at most two entries and one domain metadata sidecar.
      assert(sidecars.size == 4)
      val sidecarSize = sidecars.map(_.sizeInBytes).sum
      assert(sidecars.forall(_.sizeInBytes > 0L))

      // The edited checkpoint has the same root and leaves, plus the sidecars.
      assert(editedProvider.effectiveCheckpointSizeInBytes() ==
        originalProvider.effectiveCheckpointSizeInBytes() + sidecarSize)
      assert(edited.checkpointSizeInBytes() == original.checkpointSizeInBytes() + sidecarSize)
    }
  }


  /**
   * Checks that `error` is the duplicate-key internal error for one duplicated `sidecarType` key
   * in the AMT checkpoint at `checkpointVersion`.
   */
  private def checkDuplicateKeyError(
      error: DeltaIllegalStateException,
      sidecarType: String,
      checkpointVersion: Long): Unit =
    checkError(
      exception = error,
      condition = "INTERNAL_ERROR",
      sqlState = Some("XX000"),
      parameters = Map("message" ->
        (s"The AMT checkpoint at version $checkpointVersion carries 1 duplicated $sidecarType " +
          "keys across its inline entries and non-content sidecars.")))

  test("snapshot reads of an AMT table fail on duplicated keys in their result") {
    withTestTable("amt_sidecar_snapshot_duplicate_result") {
      val name = "amt_sidecar_snapshot_duplicate_result"
      commit(name, (1 to 5).map(txn(_)), (1 to 3).map(userDomain(_)))
      checkpoint(name, incremental = false)
      val original = deltaLogForName(name).update()
      val checksum = original.checksumOpt.getOrElse(fail("expected a checksum"))
      // The checksum the snapshot is served from holds app-001 and user.domain001 twice.
      val edited = withEditedCheckpoint(original, Some(checksum.copy(
        setTransactions = Some((1 to 5).map(txn(_)) :+ txn(1, version = 9L)),
        domainMetadata = Some((1 to 3).map(userDomain(_)) :+ userDomain(1)))))(identity)

      Seq(
        ("setTransactions", "app-001", () => edited.setTransactions),
        ("domainMetadata", "user.domain001", () => edited.domainMetadata)
      ).foreach { case (kind, key, read) =>
        val logs = Log4jUsageLogger.track {
          val error = intercept[DeltaIllegalStateException](read())
          checkError(
            exception = error,
            condition = "INTERNAL_ERROR",
            sqlState = Some("XX000"),
            parameters = Map("message" ->
              s"The snapshot at version ${edited.version} has 1 duplicated keys in its $kind."))
          assert(!error.getMessage.contains(key), error)
        }
        val records = DeltaTestUtils.filterUsageRecords(
          logs, "delta.assertions.snapshot.duplicateTxnOrDomainKeys")
        assert(records.size == 1)
        assert(!records.head.blob.contains(key), records.head.blob)
      }

      // With the check off, the duplicated keys are returned as they are.
      withSQLConf(
          DeltaSQLConf.DELTA_SNAPSHOT_REJECT_DUPLICATE_TXN_AND_DOMAIN_KEYS.key -> "false") {
        assert(edited.setTransactions.count(_.appId == txn(1).appId) == 2)
        assert(edited.domainMetadata.count(_.domain == userDomain(1).domain) == 2)
      }
    }
  }

  test("the incremental writer reads the old sidecars and writes their entries inline") {
    withTestTable("amt_sidecar_incremental_base") {
      val name = "amt_sidecar_incremental_base"
      val txns = (1 to 5).map(txn(_))
      val domains = (1 to 4).map(userDomain(_))
      commit(name, txns, domains)
      val cp = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val spilledCp = spilled(deltaLog, cp)
      sql(s"INSERT INTO $name VALUES (2)")

      val written = writeIncrementalOnEditedBase(name, actionsToCommit = Seq(txn(6))) { base =>
        base.copy(
          inlineSetTransactions = spilledCp.txns,
          inlineDomainMetadatas = spilledCp.domainMetadata,
          nonContentSidecars = spilledCp.sidecars)
      }
      assert(written.sidecars.isEmpty)
      assert(written.txns.toSet == (txns :+ txn(6)).toSet)
      assert(userDomains(written.domainMetadata) == domains.toSet)
    }
  }

  test("the incremental base exposes the old checkpoint's typed sidecars") {
    withTestTable("amt_sidecar_base_field") {
      val name = "amt_sidecar_base_field"
      commit(name, txns = (1 to 3).map(txn(_)))
      checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val original = deltaLog.update()
      val edited = withEditedCheckpoint(original)(spilled(deltaLog, _))
      val editedProvider = amtProvider(edited).get
      val base = new BaseAMTCheckpointActionsProvider(spark, deltaLog, editedProvider).load()
      assert(base.inlineSetTransactions.isEmpty)
      assert(base.nonContentSidecars == editedProvider.checkpointAction.sidecars)
      // Three txns in sidecars of at most two entries.
      assert(AMTNonContentSidecars.sidecarsOfType(base.nonContentSidecars, SidecarType.Type.Txn)
        .size == 2)
    }
  }

  test("a key duplicated across the old checkpoint's inline entries and sidecars fails the " +
      "incremental write") {
    withTestTable("amt_sidecar_writer_duplicate") {
      val name = "amt_sidecar_writer_duplicate"
      commit(name, (1 to 5).map(txn(_)), (1 to 3).map(userDomain(_)))
      val cp = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val spilledCp = spilled(deltaLog, cp)

      // app-001 is inline (version 9) and in a sidecar (version 1).
      val txnLogs = Log4jUsageLogger.track {
        val error = intercept[DeltaIllegalStateException] {
          writeIncrementalOnEditedBase(name) { base =>
            base.copy(
              inlineSetTransactions = Seq(txn(1, version = 9L)),
              inlineDomainMetadatas = spilledCp.domainMetadata,
              nonContentSidecars = spilledCp.sidecars)
          }
        }
        checkDuplicateKeyError(error, SidecarType.Type.Txn, cp.contentRoot.version)
      }
      assert(countRecords(txnLogs, AMTUsageLogs.ALERT_NON_CONTENT_SIDECAR_DUPLICATE_KEY) == 1)

      // user.domain001 is inline and in the domain metadata sidecar.
      val domainError = intercept[DeltaIllegalStateException] {
        writeIncrementalOnEditedBase(name) { base =>
          base.copy(
            inlineSetTransactions = Nil,
            inlineDomainMetadatas = spilledCp.domainMetadata :+ userDomain(1),
            nonContentSidecars = spilledCp.sidecars)
        }
      }
      checkDuplicateKeyError(domainError, SidecarType.Type.DomainMetadata, cp.contentRoot.version)

      // Without duplicates the same base is written in full.
      val written = writeIncrementalOnEditedBase(name) { base =>
        base.copy(
          inlineSetTransactions = Nil,
          inlineDomainMetadatas = spilledCp.domainMetadata,
          nonContentSidecars = spilledCp.sidecars)
      }
      assert(written.txns.toSet == (1 to 5).map(txn(_)).toSet)
      assert(userDomains(written.domainMetadata) == (1 to 3).map(userDomain(_)).toSet)
    }
  }

  // ---- Set transaction retention of incremental AMT writes. ----

  private val txnRetentionDuration = "interval 1 days"

  /**
   * Txns committed under a 1-day retention: `live` (updated now), `noLastUpdated` and `expired`
   * (updated at the epoch). Only `live` survives the retention.
   */
  private case class RetentionTxns(
      live: Seq[SetTransaction],
      noLastUpdated: Seq[SetTransaction],
      expired: Seq[SetTransaction]) {
    def all: Seq[SetTransaction] = live ++ noLastUpdated ++ expired
  }

  private def retentionTxns(): RetentionTxns = {
    val now = System.currentTimeMillis()
    RetentionTxns(
      live = (1 to 3).map(txn(_, lastUpdated = Some(now))),
      noLastUpdated = (4 to 5).map(txn(_)),
      expired = (6 to 7).map(txn(_, lastUpdated = Some(0L))))
  }

  private def setTxnRetention(name: String): Unit =
    sql(s"ALTER TABLE $name SET TBLPROPERTIES " +
      s"('delta.setTransactionRetentionDuration' = '$txnRetentionDuration')")

  /** Txns of `name`'s latest snapshot, from a snapshot rebuilt from storage. */
  private def latestSnapshotTxns(name: String): (Set[SetTransaction], Set[SetTransaction]) = {
    DeltaLog.clearCache()
    val snapshot = deltaLogForName(name).update()
    (snapshot.setTransactions.toSet, reconstructed(snapshot)._1)
  }

  {
    // Built per scenario, so the live txns are fresh when the scenario commits them.
    var txns: RetentionTxns = null
    testAcrossAMTCheckpointScenarios(
      "a checkpoint under a txn retention holds the same txns as the snapshot and a full rewrite",
      "amt_txn_retention")(
      setup = setTxnRetention,
      inlineCheckpointTriggerActionsOrSQL = Some { _ =>
        txns = retentionTxns()
        Left((txns.all, DeltaOperations.ManualUpdate))
      }) { context =>
      val name = context.tableName
      assert(context.checkpoint.sidecars.isEmpty)
      // Expired txns and txns with no lastUpdated are dropped, as snapshot state reconstruction
      // (InMemoryLogReplay) drops them.
      assert(context.checkpoint.txns.toSet == txns.live.toSet)
      assert(latestSnapshotTxns(name) == ((txns.live.toSet, txns.live.toSet)))
      val fullRewrite = checkpoint(name, incremental = false)
      assert(fullRewrite.txns.toSet == txns.live.toSet)
    }
  }

  {
    var txns: RetentionTxns = null
    testAcrossAMTCheckpointScenarios(
      "a commit that sets the txn retention applies it to its own incremental checkpoint",
      "amt_txn_retention_same_commit",
      deferredScenarios = Nil)(
      inlineCheckpointTriggerActionsOrSQL = Some { name =>
        txns = retentionTxns()
        val metadata = deltaLogForName(name).update().metadata
        val withRetention = metadata.copy(configuration = metadata.configuration +
          (DeltaConfigs.TRANSACTION_ID_RETENTION_DURATION.key -> txnRetentionDuration))
        Left((Seq[Action](withRetention) ++ txns.all, DeltaOperations.ManualUpdate))
      }) { context =>
      // The read snapshot has no retention; the retention comes from the committed metadata.
      assert(context.checkpoint.txns.toSet == txns.live.toSet)
      assert(latestSnapshotTxns(context.tableName) == ((txns.live.toSet, txns.live.toSet)))
    }
  }

  test("an incremental write drops the expired txns of the old checkpoint's sidecars") {
    withTestTable("amt_txn_retention_sidecar_base") {
      val name = "amt_txn_retention_sidecar_base"
      val txns = retentionTxns()
      commit(name, txns.all)
      val cp = checkpoint(name, incremental = false)
      val deltaLog = deltaLogForName(name)
      val sidecars = spilled(deltaLog, cp).sidecars
      val retentionTimestamp = Some(System.currentTimeMillis() - 24L * 60 * 60 * 1000)

      def writeWithSpilledTxns(retention: Option[Long]): Checkpoint =
        writeIncrementalOnEditedBase(name, minSetTransactionRetentionTimestamp = retention) {
          base => base.copy(inlineSetTransactions = Nil, nonContentSidecars = sidecars)
        }
      assert(writeWithSpilledTxns(retentionTimestamp).txns.toSet == txns.live.toSet)
      assert(writeWithSpilledTxns(None).txns.toSet == txns.all.toSet)
    }
  }
}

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

import java.util.UUID

import scala.collection.mutable
import scala.util.Random

import org.apache.spark.sql.delta.{AdaptiveMetadataTableFeature, CheckpointPolicy, DeltaConfigs, DeltaLog, DeltaOperations, DomainMetadataTableFeature, Snapshot, TableFeature}
import org.apache.spark.sql.delta.actions.{DomainMetadata, SetTransaction, SidecarType}
import org.apache.spark.sql.delta.actions.TableFeatureProtocolUtils._
import org.apache.spark.sql.delta.amt.AMTNonContentMetadataCorrectnessSuite._
import org.apache.spark.sql.delta.sources.DeltaSQLConf

/**
 * End-to-end correctness of the non-content metadata of a table, its set transactions and domain
 * metadata, as the Snapshot APIs return them.
 *
 * A seeded generator builds a scenario up front: a sequence of commits of new, bumped and expiring
 * txns and of new, updated and removed user domains, INSERTs, a txn retention that turns on part
 * way, and full or incremental checkpoints between the commits. The same scenario is replayed on
 * four tables:
 *  - AMT with non-content sidecars on;
 *  - AMT with non-content sidecars off;
 *  - non-AMT with classic (V1) checkpoints;
 *  - non-AMT with V2 checkpoints.
 * After every step the latest snapshot, from `update()` and from storage after the DeltaLog cache
 * is cleared, must return the txns and user domains of an in-memory model of the scenario, from
 * every API (setTransactions, transactions, numOfSetTransactions, txnVersion and domainMetadata,
 * plus the state reconstruction after every checkpoint and every third step). At the end every
 * checkpointed version, read with getSnapshotAt, must match the model of its version, and the
 * four tables must have seen the same states. The AMT checkpoints with sidecars on must also
 * follow the sidecar write policy.
 *
 * The thresholds and the per-sidecar cap are lowered, so a scenario of a few dozen commits spills
 * both kinds into several sidecars and falls back below the thresholds again. The CRC limits are
 * lowered too, so the snapshots serve the txns and domains from the CRC and from the state
 * reconstruction as the scenario grows and shrinks.
 *
 * A failing check names the seed, the table variant and the step. Set the env variable
 * `AMT_NON_CONTENT_METADATA_FUZZ_SEEDS` ([[AMTNonContentMetadataCorrectnessSuite.seedsEnvVar]]) to
 * a comma separated list of seeds to replay other scenarios.
 */
class AMTNonContentMetadataCorrectnessSuite extends AMTCheckpointTestBase {

  // Only `adaptiveMetadata-dev` tables write non-content sidecars (see
  // AMTWriteHelper.writeNonContentSidecarsIfNeeded), so the AMT tables of this suite have it.
  override protected def amtTableFeature: TableFeature = AdaptiveMetadataTableFeature

  /** The lowered sidecar and CRC limits that every variant runs with. */
  private val limitConfs: Seq[(String, String)] = Seq(
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD.key -> threshold.toString,
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_DOMAIN_METADATA_THRESHOLD.key -> threshold.toString,
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR.key -> maxPerSidecar.toString,
    DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
    DeltaSQLConf.DELTA_MAX_SET_TRANSACTIONS_IN_CRC.key -> maxInCrc.toString,
    DeltaSQLConf.DELTA_MAX_DOMAIN_METADATAS_IN_CRC.key -> maxInCrc.toString)

  // ---- The scenario. ----

  /** One step of a scenario. */
  private sealed trait Step

  /** A commit of `txns` and `domains`, no key twice. */
  private case class Commit(txns: Seq[SetTransaction], domains: Seq[DomainMetadata])
    extends Step {

    override def toString: String =
      s"Commit(txns=${txns.map(t => s"${t.appId}@${t.version}/${t.lastUpdated}")}, " +
        s"domains=${domains.map(d => if (d.removed) s"-${d.domain}" else d.domain)})"
  }

  /** An INSERT of one row, which may write system domains (they stay inline). */
  private case object Insert extends Step

  /** Sets the txn retention table property, which expires txns on read. */
  private case object SetRetention extends Step

  /** A checkpoint: in AMT, a full or an incremental manifest commit; else a V1 or V2 checkpoint. */
  private case class CheckpointStep(incremental: Boolean) extends Step

  /** A txn retention cutoff that is valid for the whole test (the retention is 1 day). */
  private def retentionCutoff: Long = System.currentTimeMillis() - 24L * 60 * 60 * 1000

  /**
   * The model of the non-content metadata of a table: the latest txn of each appId and the latest
   * live domain of each name, plus whether the txn retention is set. A removal deletes the domain.
   */
  private case class Model(
      txns: Map[String, SetTransaction] = Map.empty,
      domains: Map[String, DomainMetadata] = Map.empty,
      retention: Boolean = false) {

    def after(step: Step): Model = step match {
      case Commit(newTxns, newDomains) =>
        val (removed, written) = newDomains.partition(_.removed)
        copy(
          txns = txns ++ newTxns.map(t => t.appId -> t),
          domains = domains -- removed.map(_.domain) ++ written.map(d => d.domain -> d))
      case SetRetention => copy(retention = true)
      case Insert | CheckpointStep(_) => this
    }

    /**
     * The txns that a reader sees: under the retention, only txns updated after the cutoff (as
     * InMemoryLogReplay, a txn without lastUpdated expires too).
     */
    def visibleTxns: Map[String, SetTransaction] =
      if (!retention) txns else {
        val cutoff = retentionCutoff
        txns.filter { case (_, t) => t.lastUpdated.exists(_ > cutoff) }
      }

    def visible: (Set[SetTransaction], Set[DomainMetadata]) =
      (visibleTxns.values.toSet, domains.values.toSet)
  }

  private def txnId(i: Int): String = f"app-$i%03d"

  private def domainName(i: Int): String = f"user.domain$i%03d"

  private def isUserDomain(domain: String): Boolean = domain.startsWith("user.")

  /**
   * Generates a scenario of `numSteps` steps from `seed`. Most commits are small; some are bursts
   * that move a kind across its threshold in either direction (many new keys, or many removals
   * and expiring bumps). The first burst comes early and is followed by a full checkpoint, so
   * every scenario spills. A random subset of steps is followed by a checkpoint.
   */
  private def generate(seed: Long, numSteps: Int): Seq[Step] = {
    val rnd = new Random(seed)
    val now = System.currentTimeMillis()
    val steps = mutable.ArrayBuffer[Step]()
    var model = Model()
    var nextTxn = 0
    var nextDomain = 0
    val removedDomains = mutable.LinkedHashSet[String]()
    val firstBurst = 1 + rnd.nextInt(numSteps / 4)
    val retentionStep =
      if (rnd.nextInt(3) == 0) None else Some(numSteps / 3 + rnd.nextInt(numSteps / 2))

    def lastUpdated(): Option[Long] = rnd.nextInt(10) match {
      case 0 | 1 => Some(0L)
      case 2 => None
      case _ => Some(now)
    }
    def pick[T](from: Seq[T], n: Int): Seq[T] = rnd.shuffle(from).take(n)

    def add(step: Step): Unit = {
      steps += step
      model = model.after(step)
    }

    for (i <- 0 until numSteps) {
      if (retentionStep.contains(i)) {
        add(SetRetention)
      } else if (i != firstBurst && rnd.nextInt(10) == 0) {
        add(Insert)
      } else {
        val burst = i == firstBurst || rnd.nextInt(6) == 0
        def size(): Int = if (burst) threshold + maxPerSidecar + rnd.nextInt(2 * maxPerSidecar)
          else rnd.nextInt(3)
        val numNewTxns = if (burst && rnd.nextBoolean() && i != firstBurst) 0 else size()
        val newTxns = (0 until numNewTxns).map { _ =>
          nextTxn += 1
          SetTransaction(txnId(nextTxn), version = 1L, lastUpdated = lastUpdated())
        }
        val numBumps = if (burst) rnd.nextInt(model.txns.size + 1) else rnd.nextInt(3)
        val bumps = pick(model.txns.values.toSeq, numBumps).map { t =>
          t.copy(version = t.version + 1, lastUpdated = lastUpdated())
        }
        val live = model.domains.keys.toSeq
        val numRemovals =
          if (burst && rnd.nextBoolean()) rnd.nextInt(live.size + 1) else rnd.nextInt(2)
        val removals = pick(live, numRemovals)
        val updates = pick(live.filterNot(removals.contains), if (burst) 3 else rnd.nextInt(2))
        val numNewDomains =
          if (burst && numRemovals > 0 && i != firstBurst) 0 else size()
        val newDomains = (0 until numNewDomains).map { _ =>
          // Sometimes re-add a removed domain, whose tombstone is still in the log.
          val readd = removedDomains.headOption.filter(_ => rnd.nextInt(3) == 0)
          readd.foreach(removedDomains -= _)
          readd.getOrElse { nextDomain += 1; domainName(nextDomain) }
        }
        removedDomains ++= removals
        val domains =
          removals.map(d => DomainMetadata(d, "{}", removed = true)) ++
            (updates ++ newDomains).map { d =>
              DomainMetadata(d, s"""{"step":$i,"value":${rnd.nextInt(1000)}}""", removed = false)
            }
        val txns = newTxns ++ bumps
        // A commit without actions would only add a version; give it one new txn instead.
        if (txns.isEmpty && domains.isEmpty) {
          nextTxn += 1
          add(Commit(Seq(SetTransaction(txnId(nextTxn), 1L, Some(now))), Nil))
        } else {
          add(Commit(txns, domains))
        }
      }
      if (i == firstBurst) {
        add(CheckpointStep(incremental = false))
      } else if (rnd.nextInt(10) < 3) {
        add(CheckpointStep(incremental = rnd.nextBoolean()))
      }
    }
    steps.toSeq
  }

  // ---- The table variants. ----

  /** A table variant that a scenario is replayed on. */
  private sealed abstract class Variant(val name: String) {
    /** Extra confs of this variant for the whole replay. */
    def confs: Seq[(String, String)] = Nil

    def createTable(table: String): Unit

    /** Checkpoints `table` at its latest version. */
    def checkpointNow(table: String, incremental: Boolean): Unit

    override def toString: String = name
  }

  private abstract class AMTVariant(name: String, val sidecarsEnabled: Boolean)
    extends Variant(name) {

    override def confs: Seq[(String, String)] =
      Seq(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED.key -> sidecarsEnabled.toString)

    override def createTable(table: String): Unit =
      createAMTTable(table, checkpointInterval = Int.MaxValue)

    override def checkpointNow(table: String, incremental: Boolean): Unit =
      commitCheckpoint(deltaLogForName(table), incremental)
  }

  private object AMTWithSidecars extends AMTVariant("AMT, sidecars on", sidecarsEnabled = true)

  private object AMTWithoutSidecars
    extends AMTVariant("AMT, sidecars off", sidecarsEnabled = false)

  private abstract class NonAMTVariant(name: String, val policy: CheckpointPolicy.Policy)
    extends Variant(name) {

    override def createTable(table: String): Unit = {
      sql(
        s"""CREATE TABLE $table (id INT) USING DELTA
           |TBLPROPERTIES (
           |  '${propertyKey(DomainMetadataTableFeature)}' = '$FEATURE_PROP_SUPPORTED',
           |  'delta.columnMapping.mode' = 'id',
           |  'delta.enableDeletionVectors' = 'true',
           |  '${DeltaConfigs.CHECKPOINT_POLICY.key}' = '${policy.name}',
           |  'delta.checkpointInterval' = '${Int.MaxValue}')""".stripMargin)
      val metadata = deltaLogForName(table).update().metadata
      assert(DeltaConfigs.CHECKPOINT_POLICY.fromMetaData(metadata) == policy)
    }

    // A non-AMT (V1 or V2) checkpoint has no incremental form, so both kinds write the same one.
    override def checkpointNow(table: String, incremental: Boolean): Unit = {
      val deltaLog = deltaLogForName(table)
      val version = deltaLog.update().version
      deltaLog.checkpoint()
      val lastCheckpoint = deltaLog.readLastCheckpointFile()
        .getOrElse(fail(s"No _last_checkpoint after the checkpoint at v$version"))
      assert(lastCheckpoint.version == version)
      assert(lastCheckpoint.v2Checkpoint.nonEmpty == (policy == CheckpointPolicy.V2),
        s"expected a ${policy.name} checkpoint at v$version: $lastCheckpoint")
    }
  }

  private object NonAMTV1 extends NonAMTVariant("non-AMT, V1 checkpoints", CheckpointPolicy.Classic)

  private object NonAMTV2 extends NonAMTVariant("non-AMT, V2 checkpoints", CheckpointPolicy.V2)

  private val variants: Seq[Variant] =
    Seq(AMTWithSidecars, AMTWithoutSidecars, NonAMTV1, NonAMTV2)

  // ---- Replay and checks. ----

  /**
   * What a replay saw: the txns and user domains that the table returned after each step, and how
   * often each kind spilled.
   */
  private case class ReplayResult(
      states: Seq[(Set[SetTransaction], Set[DomainMetadata])],
      numTxnSpills: Int,
      numDomainSpills: Int)

  /** Txns and domains as snapshot state reconstruction sees them (it bypasses the CRC). */
  private def reconstructed(snapshot: Snapshot): (Set[SetTransaction], Set[DomainMetadata]) = {
    val actions = snapshot.stateDS.collect()
    (actions.flatMap(a => Option(a.txn)).toSet,
      actions.flatMap(a => Option(a.domainMetadata)).filter(d => isUserDomain(d.domain)).toSet)
  }

  /** Asserts that every non-content metadata API of `snapshot` returns the state of `model`. */
  private def assertSnapshotMatches(
      snapshot: Snapshot,
      model: Model,
      checkReconstruction: Boolean): Unit = {
    val (expectedTxns, expectedDomains) = model.visible
    val txns = snapshot.setTransactions
    assert(txns.map(_.appId).distinct.size == txns.size, s"duplicate appIds in $txns")
    assert(txns.toSet == expectedTxns, "setTransactions")
    assert(snapshot.transactions == model.visibleTxns.map { case (id, t) => id -> t.version },
      "transactions")
    assert(snapshot.numOfSetTransactions == expectedTxns.size, "numOfSetTransactions")
    val domains = snapshot.domainMetadata
    assert(domains.map(_.domain).distinct.size == domains.size, s"duplicate domains in $domains")
    assert(!domains.exists(_.removed), s"removed domains in $domains")
    assert(domains.filter(d => isUserDomain(d.domain)).toSet == expectedDomains,
      "domainMetadata")
    if (checkReconstruction) {
      assert(reconstructed(snapshot) == ((expectedTxns, expectedDomains)), "stateDS")
    }
  }

  /** Asserts the txn idempotency check sees the model: a few known appIds and a missing one. */
  private def assertTxnVersions(table: String, model: Model, rnd: Random): Unit = {
    val txn = deltaLogForName(table).startTransaction()
    val visible = model.visibleTxns
    val ids = rnd.shuffle(model.txns.keys.toSeq).take(3) :+ "app-missing"
    ids.foreach { id =>
      assert(txn.txnVersion(id) == visible.get(id).map(_.version).getOrElse(-1L),
        s"txnVersion($id)")
    }
  }

  /**
   * Asserts the AMT checkpoint at `version` keeps to the sidecar write policy: with sidecars on, a
   * kind with sidecars keeps none of its spillable entries inline, no sidecar holds more than the
   * cap, no key is both inline and in a sidecar, and a kind whose live set is above its threshold
   * has sidecars; with sidecars off, there are no non-content sidecars. In both, the checkpoint's
   * entries, read as a reader does, are those of `model`. Returns whether each kind spilled.
   */
  private def assertAMTCheckpointLayout(
      table: String,
      variant: AMTVariant,
      version: Long,
      model: Model,
      snapshot: Snapshot): (Boolean, Boolean) = {
    val deltaLog = deltaLogForName(table)
    val cp = checkpointAt(deltaLog, version).getOrElse(fail(s"No AMT checkpoint at v$version"))
    val txnSidecars = AMTNonContentSidecars.sidecarsOfType(cp, SidecarType.Type.Txn)
    val dmSidecars = AMTNonContentSidecars.sidecarsOfType(cp, SidecarType.Type.DomainMetadata)
    val sidecarTxns = AMTNonContentSidecarReader.readTxnSidecars(deltaLog, cp.sidecars)
    val sidecarDomains =
      AMTNonContentSidecarReader.readDomainMetadataSidecars(deltaLog, cp.sidecars)
    if (!variant.sidecarsEnabled) {
      assert(txnSidecars.isEmpty && dmSidecars.isEmpty, s"sidecars with the switch off: $cp")
    }
    (txnSidecars ++ dmSidecars).foreach { sidecar =>
      val numEntries = AMTNonContentSidecars.numEntries(sidecar)
      assert(numEntries.exists(n => n > 0 && n <= maxPerSidecar), s"sidecar entries: $sidecar")
    }
    if (txnSidecars.nonEmpty) {
      assert(cp.txns.isEmpty, s"inline txns next to txn sidecars: ${cp.txns}")
    }
    if (dmSidecars.nonEmpty) {
      assert(!cp.domainMetadata.exists(AMTNonContentSidecars.isSpillable),
        s"inline spillable domains next to domain sidecars: ${cp.domainMetadata}")
    }
    val allTxns = cp.txns ++ sidecarTxns
    val allDomains = cp.domainMetadata ++ sidecarDomains
    assert(allTxns.map(_.appId).distinct.size == allTxns.size, s"duplicate appIds: $allTxns")
    assert(allDomains.map(_.domain).distinct.size == allDomains.size,
      s"duplicate domains: $allDomains")
    // A reused txn sidecar may still hold txns that expired since it was written; readers drop
    // them, so they are dropped here too.
    val visibleCheckpointTxns = if (!model.retention) allTxns else {
      val cutoff = retentionCutoff
      allTxns.filter(_.lastUpdated.exists(_ > cutoff))
    }
    val (expectedTxns, expectedDomains) = model.visible
    assert(visibleCheckpointTxns.toSet == expectedTxns, "checkpoint txns")
    assert(allDomains.filter(d => isUserDomain(d.domain)).toSet == expectedDomains,
      "checkpoint domains")
    if (variant.sidecarsEnabled) {
      if (expectedTxns.size > threshold) {
        assert(txnSidecars.nonEmpty, s"${expectedTxns.size} txns stay inline")
      }
      val numAlwaysInline =
        snapshot.domainMetadata.count(d => AMTNonContentSidecars.isAlwaysInlineDomain(d.domain))
      if (expectedDomains.nonEmpty && expectedDomains.size + numAlwaysInline > threshold) {
        assert(dmSidecars.nonEmpty, s"${expectedDomains.size} user domains stay inline")
      }
    }
    (txnSidecars.nonEmpty, dmSidecars.nonEmpty)
  }

  /** Replays `scenario` on a new table of `variant`, checking every step against the model. */
  private def replay(variant: Variant, scenario: Seq[Step], clue: String): ReplayResult = {
    // A unique name per replay, so that a replay never sees a table or a cached log left over by
    // an earlier replay or test.
    val table = s"nc_metadata_${variant.getClass.getSimpleName.filter(_.isLetterOrDigit)}_" +
      UUID.randomUUID().toString.replace("-", "")
    val rnd = new Random(scenario.size)
    val states = mutable.ArrayBuffer[(Set[SetTransaction], Set[DomainMetadata])]()
    // The model of each version of the table, and the versions that have a checkpoint.
    val versionModels = mutable.Map[Long, Model]()
    val checkpointVersions = mutable.ArrayBuffer[Long]()
    var numTxnSpills = 0
    var numDomainSpills = 0
    withConf(limitConfs ++ variant.confs: _*) {
      withTable(table) {
        variant.createTable(table)
        var model = Model()
        var version = deltaLogForName(table).update().version
        versionModels(version) = model
        scenario.zipWithIndex.foreach { case (step, i) =>
          withClue(s"$clue, variant '$variant', step $i ($step): ") {
            val deltaLog = deltaLogForName(table)
            step match {
              case Commit(txns, domains) =>
                deltaLog.startTransaction().commit(txns ++ domains, DeltaOperations.ManualUpdate)
              case Insert => sql(s"INSERT INTO $table VALUES ($i)")
              case SetRetention =>
                sql(s"ALTER TABLE $table SET TBLPROPERTIES " +
                  s"('${DeltaConfigs.TRANSACTION_ID_RETENTION_DURATION.key}' = " +
                  s"'$txnRetentionDuration')")
              case CheckpointStep(incremental) => variant.checkpointNow(table, incremental)
            }
            model = model.after(step)
            val snapshot = deltaLog.update()
            version = snapshot.version
            versionModels(version) = model
            assertSnapshotMatches(snapshot, model, checkReconstruction = false)
            assertTxnVersions(table, model, rnd)
            DeltaLog.clearCache()
            val fresh = deltaLogForName(table).update()
            assert(fresh.version == version)
            // The state reconstruction is the slowest check, so it runs after every checkpoint and
            // every third step.
            assertSnapshotMatches(fresh, model,
              checkReconstruction = step.isInstanceOf[CheckpointStep] || i % 3 == 0)
            (step, variant) match {
              case (CheckpointStep(_), amt: AMTVariant) =>
                val (txnSpill, domainSpill) =
                  assertAMTCheckpointLayout(table, amt, version, model, fresh)
                if (txnSpill) numTxnSpills += 1
                if (domainSpill) numDomainSpills += 1
              case _ =>
            }
            if (step.isInstanceOf[CheckpointStep]) checkpointVersions += version
            // What the table returned, not the model, so that the variants are compared.
            states += ((fresh.setTransactions.toSet,
              fresh.domainMetadata.filter(d => isUserDomain(d.domain)).toSet))
          }
        }
        // Every checkpointed version, and a few others, read back through getSnapshotAt.
        val otherVersions = rnd.shuffle(versionModels.keys.toSeq).take(3)
        (checkpointVersions ++ otherVersions).distinct.sorted.foreach { v =>
          withClue(s"$clue, variant '$variant', getSnapshotAt($v): ") {
            DeltaLog.clearCache()
            val snapshot = deltaLogForName(table).getSnapshotAt(v)
            assertSnapshotMatches(snapshot, versionModels(v), checkReconstruction = true)
          }
        }
      }
    }
    ReplayResult(states.toSeq, numTxnSpills, numDomainSpills)
  }

  /**
   * Replays `scenario` on every variant and checks they all saw the same states. With
   * `expectSpills`, the AMT table with sidecars on must have spilled both kinds at least once.
   */
  private def replayOnAllVariants(
      scenario: Seq[Step],
      clue: String,
      expectSpills: Boolean = true): Unit = {
    val results = variants.map(v => v -> replay(v, scenario, clue))
    val (firstVariant, firstResult) = results.head
    results.tail.foreach { case (variant, result) =>
      result.states.zip(firstResult.states).zipWithIndex.foreach { case ((actual, expected), i) =>
        assert(actual == expected,
          s"$clue: '$variant' and '$firstVariant' disagree after step $i (${scenario(i)})")
      }
    }
    if (expectSpills) {
      val sidecarResult = results.collectFirst { case (AMTWithSidecars, r) => r }.get
      assert(sidecarResult.numTxnSpills > 0 && sidecarResult.numDomainSpills > 0,
        s"$clue: the scenario never spilled both kinds: $sidecarResult")
    }
  }

  private def seeds: Seq[Long] = sys.env.get(seedsEnvVar)
    .map(_.split(",").map(_.trim).filter(_.nonEmpty).map(_.toLong).toSeq)
    .getOrElse(defaultSeeds)

  // ---- Tests. ----

  seeds.foreach { seed =>
    test(s"generated scenario (seed $seed): txns and domains match the model on every variant") {
      replayOnAllVariants(generate(seed, numGeneratedSteps), s"seed $seed")
    }
  }

  private val now = System.currentTimeMillis()

  private def liveTxns(ids: Range, version: Long = 1L): Seq[SetTransaction] =
    ids.map(i => SetTransaction(txnId(i), version, Some(now)))

  private def userDomains(ids: Range, value: Int = 0): Seq[DomainMetadata] =
    ids.map(i => DomainMetadata(domainName(i), s"""{"value":$value}""", removed = false))

  private def spillingCommit: Commit =
    Commit(liveTxns(1 to threshold + 2 * maxPerSidecar), userDomains(1 to threshold + 4))

  test("scripted: back-to-back checkpoints keep txns and domains on every variant") {
    replayOnAllVariants(Seq(
      spillingCommit,
      CheckpointStep(incremental = false),
      CheckpointStep(incremental = true),
      CheckpointStep(incremental = true),
      CheckpointStep(incremental = false),
      Commit(liveTxns(2 to 3, version = 2L), userDomains(4 to 5, value = 1)),
      CheckpointStep(incremental = true),
      CheckpointStep(incremental = false)),
      "scripted checkpoints in a row")
  }

  test("scripted: commits after a spilled checkpoint match the model on every variant") {
    replayOnAllVariants(Seq(
      spillingCommit,
      CheckpointStep(incremental = false),
      Commit(liveTxns(20 to 21), Nil),
      Commit(Nil, userDomains(20 to 21)),
      Commit(liveTxns(1 to 1, version = 5L),
        Seq(DomainMetadata(domainName(1), "{}", removed = true))),
      Insert,
      Commit(Nil, userDomains(1 to 1, value = 7)),
      CheckpointStep(incremental = true),
      Commit(liveTxns(22 to 22), userDomains(22 to 22)),
      CheckpointStep(incremental = false)),
      "scripted checkpoint then five commits")
  }

  test("scripted: the txn retention expires txns right after a spilled checkpoint") {
    val expired = (30 to 34).map(i => SetTransaction(txnId(i), 1L, Some(0L)))
    val noLastUpdated = (35 to 36).map(i => SetTransaction(txnId(i), 1L, None))
    replayOnAllVariants(Seq(
      Commit(liveTxns(1 to 4) ++ expired ++ noLastUpdated, userDomains(1 to threshold + 1)),
      CheckpointStep(incremental = false),
      // Only the metadata changes, so an incremental AMT checkpoint reuses the txn sidecars that
      // hold the now expired txns, which readers must drop.
      SetRetention,
      CheckpointStep(incremental = true),
      // A txn change rewrites the txn kind, which prunes the expired txns and goes inline.
      Commit(liveTxns(1 to 1, version = 2L), Nil),
      CheckpointStep(incremental = true),
      CheckpointStep(incremental = false)),
      "scripted retention after a spilled checkpoint")
  }
}

private object AMTNonContentMetadataCorrectnessSuite {
  /** The lowered inline threshold of both kinds. */
  val threshold = 5

  /** The lowered cap of entries per non-content sidecar. */
  val maxPerSidecar = 3

  /** The lowered limit of txns and of domains that the CRC holds. */
  val maxInCrc = 8

  /** The env variable with a comma separated list of seeds that replaces [[defaultSeeds]]. */
  val seedsEnvVar = "AMT_NON_CONTENT_METADATA_FUZZ_SEEDS"

  val defaultSeeds: Seq[Long] = Seq(11L, 23L, 47L)

  val numGeneratedSteps = 30

  val txnRetentionDuration = "interval 1 days"
}

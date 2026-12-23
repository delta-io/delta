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

package org.apache.spark.sql.delta.amt

import java.io.{File, FilterOutputStream, InterruptedIOException, IOException, OutputStream}
import java.net.{SocketTimeoutException, URI}
import java.util.{Map => JavaMap}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import com.databricks.spark.util.{Log4jUsageLogger, MetricDefinitions, UsageRecord}
import org.apache.spark.sql.delta.{AdaptiveMetadataTableFeature, Checkpoints, CommitStats, DeltaColumnMapping, DeltaLog, DeltaOperations, LastCheckpointInfo, RowId, Snapshot}
import org.apache.spark.sql.delta.DeltaTestUtils.countSparkJobs
import org.apache.spark.sql.delta.actions.{Action, AddFile, Checkpoint, ContentRoot, DeletionVectorDescriptor, DomainMetadata, SetTransaction, SingleAction}
import org.apache.spark.sql.delta.coordinatedcommits.TrackingInMemoryCommitCoordinatorBuilder
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, FileNames, JsonUtils}
import io.delta.storage.commit.CoordinatedCommitsUtils.getBackfilledDeltaFilePath
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileAlreadyExistsException, FSDataOutputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.mapreduce.TaskAttemptID
import org.apache.hadoop.util.Progressable
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.{MemoryManager, ParquetFileReader, ParquetOutputFormat}

import org.apache.spark.{SparkException, SparkNumberFormatException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StructType, TimestampNTZType, TimestampType}

class AMTCheckpointWriteSuite extends AMTCheckpointTestBase {

  import testImplicits._

  /**
   * The nested `(name, type, field id)` shape of a persisted struct, recursing into sub-structs so
   * per-field Iceberg ids are covered. Comparing an on-disk struct's shape to the schema
   * `AMTPartitionValues`/`AMTContentStats` declare verifies the writer stamped exactly the declared
   * names, types and ids.
   */
  private def fieldIdShape(schema: StructType): Seq[(String, String, Long)] =
    schema.fields.toSeq.flatMap { field =>
      val id = field.metadata.getLong(ParquetUtils.FIELD_ID_METADATA_KEY)
      field.dataType match {
        case nested: StructType => (field.name, "struct", id) +: fieldIdShape(nested)
        case dataType => Seq((field.name, dataType.sql, id))
      }
    }

  test("interval boundary emits a follow-up OPTIMIZE CHECKPOINT commit carrying the Checkpoint") {
    withTable("amt_inline_emit") {
      val name = "amt_inline_emit"
      createAMTTable(name, checkpointInterval = 2)
      sql(s"INSERT INTO $name VALUES (1)") // v1: not an interval boundary.
      sql(s"INSERT INTO $name VALUES (2)") // v2: interval boundary -> schedule maintenance.

      val deltaLog = deltaLogForName(name)
      val path = tablePath(name)
      val snapshot = deltaLog.update()
      // The AMT is written by a follow-up OPTIMIZE CHECKPOINT commit at v3, not inline at v2.
      assert(snapshot.version == 3, "A follow-up OPTIMIZE CHECKPOINT commit lands at v3.")

      // Note the leaf may be promoted to root -- in that case no file with root naming pattern
      // will exist.
      assert(rootFiles(path).size + leafFiles(path).size > 0,
        "At least one root/leaf should be written")

      // The v2 commit carries only the user AddFile, no Checkpoint.
      val v2Actions = actionsAt(deltaLog, 2)
      assert(v2Actions.exists(_.isInstanceOf[AddFile]), "v2 carries the user AddFile.")
      assert(v2Actions.collect { case c: Checkpoint => c }.isEmpty,
        s"v2 must not carry a Checkpoint action; got: $v2Actions")

      // The v3 follow-up commit carries a single Checkpoint action and no user AddFile.
      val v3Actions = actionsAt(deltaLog, 3)
      val checkpoints = v3Actions.collect { case c: Checkpoint => c }
      assert(checkpoints.size == 1, s"Expected one Checkpoint action at v3, got: $v3Actions")
      assert(!v3Actions.exists(_.isInstanceOf[AddFile]), "v3 carries no user AddFile.")
      // The Checkpoint describes state as of v2 (the version whose maintenance it fulfills).
      assert(checkpoints.head.version == 2,
        s"Checkpoint must describe state as of v2; got ${checkpoints.head.version}")
      assert(checkpoints.head.contentRoot.version == 2,
        s"contentRoot.version must be v2; got ${checkpoints.head.contentRoot.version}")

      // The Checkpoint's contentRoot points at an on-disk manifest file. A single promoted leaf
      // keeps its leaf-* name, so accept either a root or leaf manifest.
      val rootName = new File(checkpoints.head.contentRoot.path).getName
      assert(isRootFileName(rootName) || isLeafFileName(rootName),
        "contentRoot must follow the given naming pattern")
      assert((rootFiles(path) ++ leafFiles(path)).exists(_.getName == rootName),
        s"contentRoot must reference an on-disk manifest; got $rootName")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "manifest commit checkpoint round-trips through Jackson and Spark",
      "amt_manifest_commit_serde")(
      setup = name => sql(s"INSERT INTO $name VALUES (1)"),
      inlineCheckpointTriggerActionsOrSQL = Some { _ =>
        Left((Seq(
          DomainMetadata("serialization-test", """{"value":1}""", removed = false),
          SetTransaction("serialization-app", 7L, lastUpdated = None)),
          DeltaOperations.ManualUpdate))
      }) { context =>
    val expectedCheckpoint = context.checkpoint
    assert(expectedCheckpoint.domainMetadata.contains(
      DomainMetadata("serialization-test", """{"value":1}""", removed = false)))
    assert(expectedCheckpoint.txns == Seq(
      SetTransaction("serialization-app", 7L, lastUpdated = None)))

    val snapshot = context.postCheckpointSnapshot
    val deltaLog = snapshot.deltaLog
    // A deferred checkpoint is published in the commit after the version it describes.
    val commitPath = DeltaCommitFileProvider(snapshot).deltaFile(context.manifestCommitVersion)
    val jacksonCheckpoints = deltaLog.store
      .read(commitPath, deltaLog.newDeltaHadoopConf())
      .map(Action.fromJson)
      .collect { case checkpoint: Checkpoint => checkpoint }
    val sparkCheckpoints = allowReadWithinDeltaLog {
      spark.read.schema(Action.logSchema)
        .option("mode", "FAILFAST")
        .json(commitPath.toString)
        .as[SingleAction](SingleAction.encoder)
        .collect().toSeq
        .map(_.unwrap)
        .collect { case checkpoint: Checkpoint => checkpoint }
    }

    assert(jacksonCheckpoints == Seq(expectedCheckpoint))
    assert(sparkCheckpoints == Seq(expectedCheckpoint))
  }

  testAcrossAMTCheckpointScenarios(
      "checkpoint backfills preceding commits while its manifest commit remains staged",
      "amt_checkpoint_backfill")(
      beforeTableCreation = () => {
        // Keep periodic coordinator backfill from publishing any of these commits.
        clearBuilders()
        registerBuilder(TrackingInMemoryCommitCoordinatorBuilder(batchSize = 100))
      },
      setup = name => {
        (2 to 3).foreach(i => sql(s"INSERT INTO $name VALUES ($i)"))
        val deltaLog = deltaLogForName(name)
        val snapshot = deltaLog.update()
        assert(snapshot.version == 3L)
        val commitFileProvider = DeltaCommitFileProvider(snapshot)
        val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())
        // The bootstrap manifest and both INSERTs must still need backfilling.
        (1L to snapshot.version).foreach { version =>
          val commitFile = commitFileProvider.deltaFile(version)
          assert(FileNames.isUnbackfilledDeltaFile(commitFile))
          assert(fs.exists(commitFile))
          assert(!fs.exists(getBackfilledDeltaFilePath(deltaLog.logPath, version)),
            s"v$version must not be backfilled before the tested checkpoint")
        }
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (3)"))) { context =>
    val snapshot = context.postCheckpointSnapshot
    val deltaLog = snapshot.deltaLog
    val manifestCommitVersion = context.manifestCommitVersion
    val commitFileProvider = DeltaCommitFileProvider(snapshot)
    val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())

    (0L until manifestCommitVersion).foreach { version =>
      assert(fs.exists(getBackfilledDeltaFilePath(deltaLog.logPath, version)),
        s"v$version must be backfilled before manifest commit v$manifestCommitVersion")
    }
    val manifestCommitFile = commitFileProvider.deltaFile(manifestCommitVersion)
    assert(FileNames.isUnbackfilledDeltaFile(manifestCommitFile))
    assert(fs.exists(manifestCommitFile))
    assert(!fs.exists(getBackfilledDeltaFilePath(deltaLog.logPath, manifestCommitVersion)),
      s"Manifest commit v$manifestCommitVersion must remain unbackfilled")
  }

  testAcrossAMTCheckpointScenarios(
      "small full checkpoint promotes its single distributed manifest to the root",
      "amt_root_only",
      deferredScenarios = Seq(AMTCheckpointScenario.DeferredFull))(
      setup = name => {
        sql(s"INSERT INTO $name VALUES (1)")
        sql(s"INSERT INTO $name VALUES (2)")
      }) { context =>
    val rootDataEntries = withManifestDataEntries(
      Seq(context.checkpoint.contentRoot.getAbsolutePath(context.provider.tableRoot).toString)
    )(_.count())

    assert(context.provider.leaves.isEmpty, "The root must contain no leaf pointers.")
    assert(rootDataEntries == 2L, "Both live files must be reachable as DATA entries in the root.")

    // The promoted root alone must reconstruct exactly the table's live files.
    assertLiveAddFilesRoundTrip(context)
  }

  testAcrossAMTCheckpointScenarios(
      "partition values use the typed Iceberg struct and round-trip",
      "amt_typed_partition",
      sqlConfs = leafPackingConfs,
      tableSchema =
        ("id INT" +: partitionableTestColumns.map(_.columnDef("p_"))).mkString(", "),
      partitionColumns = partitionableTestColumns.map("p_" + _.name))(
      setup = name => appendRowsAsSeparateFiles(
        name,
        numFiles = leafPackedFiles - 1,
        columnExprs = "CAST(id AS INT)" +: partitionableTestColumns.map(_.valueExpr)),
      inlineCheckpointTriggerActionsOrSQL = Some { name =>
        val cols = ("CAST(id AS INT)" +: partitionableTestColumns.map(_.valueExpr)).mkString(", ")
        Right(
          s"""INSERT INTO $name
             |SELECT $cols
             |FROM range(${leafPackedFiles - 1}, $leafPackedFiles)""".stripMargin)
      }) { context =>
    val manifests = context.provider.topLevelFiles.map(_.getPath.toString) ++
      context.provider.liveLeafManifestAbsolutePaths.map(_.toString)
    val partitionSchema = context.postCheckpointSnapshot.metadata.partitionSchema
    val (partition, pIntValues) = allowReadWithinDeltaLog {
      val manifestDf = spark.read.parquet(manifests: _*)
      val dataValues = manifestDf
        .where(col("content_type") === AMTSingleAction.ContentType.Type.Data)
        .select("partition.p_int").collect().map(_.getInt(0)).toSet
      (manifestDf.schema("partition"), dataValues)
    }
    assert(partition.nullable)
    val expectedSchema = AMTPartitionValues.persistedSchema(partitionSchema)
    assert(
      fieldIdShape(partition.dataType.asInstanceOf[StructType]) == fieldIdShape(expectedSchema),
      s"persisted partition schema did not match the expected typed shape\n" +
        s"  actual=${partition.dataType}\n  expected=$expectedSchema")
    assert(pIntValues == (0 until leafPackedFiles).toSet)

    // Every physical-name -> string partition entry must come back exactly as the log recorded it;
    // a cast that disagrees with Delta's own serialization would corrupt these silently.
    assertLiveAddFilesRoundTrip(context)
  }

  testAcrossAMTCheckpointScenarios(
      "an unpartitioned table writes no partition column at all",
      "amt_unpartitioned",
      sqlConfs = leafPackingConfs)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    // An unpartitioned table has no partition struct to persist, so `partition` is dropped from the
    // schema rather than written as a null -- Iceberg field 102 is optional. Checking the parquet
    // itself, since the reconstructed AddFile carries a `partition` either way (`forRead` adds one
    // back as a null map).
    val manifests =
      (context.provider.topLevelFiles.map(_.getPath.toString) ++
        context.provider.liveLeafManifestAbsolutePaths.map(_.toString))
    assert(manifests.nonEmpty, "Expected at least a root manifest.")
    manifests.foreach { manifest =>
      val columns = allowReadWithinDeltaLog {
        spark.read.parquet(manifest).columns.toSeq
      }
      assert(!columns.contains("partition"),
        s"an unpartitioned manifest must have no `partition` column; $manifest has $columns")
    }
  }

  // AMT persists no timestamp bounds yet (see `AMTContentStats.isSupportedBoundType`), so their
  // min/max cannot round-trip; leave the timestamp columns out of this exact round trip.
  private val roundTripColumns = allTypeColumns.values.toSeq.filterNot(column =>
    column.dataType == TimestampType || column.dataType == TimestampNTZType)
  private val roundTripColumnExprs = roundTripColumns.map(_.valueExpr)
  testAcrossAMTCheckpointScenarios(
      "typed content stats round-trip through reconstruction",
      "amt_typed_content_stats",
      tableSchema = roundTripColumns.map(_.columnDef("c_")).mkString(", "))(
      setup = name =>
        appendRowsAsSeparateFiles(name, numFiles = 2, columnExprs = roundTripColumnExprs),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name SELECT ${roundTripColumnExprs.mkString(", ")} FROM range(2, 3)"))) {
    context =>
    val snapshot = context.postCheckpointSnapshot

    val manifest = context.provider.topLevelFiles.map(_.getPath.toString).head
    val contentStats = allowReadWithinDeltaLog {
      spark.read.parquet(manifest).schema("content_stats")
    }
    assert(contentStats.nullable)
    val expectedSchema = AMTContentStats.persistedSchema(snapshot.metadata, snapshot.protocol)
    assert(
      fieldIdShape(contentStats.dataType.asInstanceOf[StructType]) == fieldIdShape(expectedSchema),
      s"persisted content_stats schema did not match the expected typed shape\n" +
        s"  actual=${contentStats.dataType}\n  expected=$expectedSchema")

    // The typed content stats must round-trip: the AddFiles reconstructed from the checkpoint must
    // carry the same stats Delta originally wrote.
    assertLiveAddFilesRoundTrip(context)
  }

  private val subMillisTsExpr = "TIMESTAMP '2026-01-01 00:00:00.123456'"
  private val subMillisTsNtzExpr = "TIMESTAMP_NTZ '2026-01-01 00:00:00.123456'"
  private val subMillisColumnExprs = Seq("CAST(id AS INT)", subMillisTsExpr, subMillisTsNtzExpr)
  testAcrossAMTCheckpointScenarios(
      "a predicate above the millisecond-truncated timestamp max still finds the row",
      "amt_sub_millis_ts",
      tableSchema = "id INT, ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ")(
      setup = name =>
        appendRowsAsSeparateFiles(name, numFiles = 2, columnExprs = subMillisColumnExprs),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name SELECT ${subMillisColumnExprs.mkString(", ")} FROM range(2, 3)"))) {
    context =>
    // Delta logs the max of a .123456 row as .123, and persisting that as the Iceberg upper bound
    // would let a reader skip the file for a predicate between the two. Read the table back from
    // the AMT checkpoint and check such a predicate still finds every row.
    val name = context.tableName
    DeltaLog.clearCache()
    val snapshot = deltaLogForName(name).update()
    assert(snapshot.checkpointProvider.isInstanceOf[AMTCheckpointProviderBase],
      s"${context.scenario.name}: expected the table to be read from an AMT checkpoint")
    val rowCount = spark.table(name).count()
    assert(rowCount > 0)
    Seq("ts" -> "TIMESTAMP", "ts_ntz" -> "TIMESTAMP_NTZ").foreach { case (column, sqlType) =>
      val matching = spark.table(name)
        .where(s"$column > $sqlType '2026-01-01 00:00:00.123200'").count()
      assert(matching == rowCount,
        s"${context.scenario.name}: $column > .123200 must find all $rowCount rows, got $matching")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "manifest pointers are stored relative to the table root",
      "amt_relative_pointers",
      // The leaf packing keeps several leaf pointers in the root to check, rather than the single
      // manifest a small table would promote.
      sqlConfs = leafPackingConfs)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    val name = context.tableName
    val provider = context.provider

    // The Checkpoint's contentRoot pointer is stored relative to the table root, i.e.
    // `metadata/root-<uuid>.parquet`, not an absolute URI.
    val rootPointer = provider.checkpointAction.contentRoot.path
    assert(rootPointer == s"${FileNames.AMT_METADATA_DIR_NAME}/${new File(rootPointer).getName}",
      s"contentRoot.path must be table-root-relative; got $rootPointer")
    assert(!new Path(rootPointer).isAbsolute,
      s"contentRoot.path must not be absolute; got $rootPointer")
    assert(isRootFileName(new File(rootPointer).getName))

    // Every leaf pointer stored in the root manifest is likewise table-root-relative.
    val leafLocations = allowReadWithinDeltaLog {
      spark.read.parquet(new File(new File(tablePath(name),
        FileNames.AMT_METADATA_DIR_NAME), new File(rootPointer).getName).toString)
        .where(col("content_type") === AMTSingleAction.ContentType.Type.DataManifest)
        .select("location").as[String].collect().toSeq
    }
    // A full rewrite hash-distributes the files across ceil(numFiles / entriesPerLeaf) writer
    // partitions and skips any empty ones, so the pointer count is a data-dependent upper bound
    // for the full rewrite; the driver-side incremental spill packs into exactly that many.
    if (context.scenario.isIncremental) {
      assert(leafLocations.size == expectedLeafCount(leafPackedFiles),
        s"$leafPackedFiles files at $entriesPerLeaf per leaf must yield "  +
          s"${expectedLeafCount(leafPackedFiles)} leaf pointers; got $leafLocations")
    } else {
      assert(leafLocations.size <= expectedLeafCount(leafPackedFiles),
        s"$leafPackedFiles files at $entriesPerLeaf per leaf must yield at most "  +
          s"${expectedLeafCount(leafPackedFiles)} leaf pointers; got $leafLocations")
    }
    leafLocations.foreach { loc =>
      assert(loc == s"${FileNames.AMT_METADATA_DIR_NAME}/${new File(loc).getName}",
        s"leaf pointer must be table-root-relative; got $loc")
      assert(isLeafFileName(new File(loc).getName))
    }

    // The pointers are stored relative on disk; the provider re-absolutizes them via
    // `liveLeafManifestAbsolutePaths`, and reconstruction driven off the manifest tree (root +
    // leaves, both stored relative) surfaces exactly the committed data files.
    val leafLocs = provider.leaves.map(_.location)
    assert(leafLocs.forall(loc =>
      loc == s"${FileNames.AMT_METADATA_DIR_NAME}/${new File(loc).getName}"),
      s"leaf pointer locations must be table-root-relative; got $leafLocs")
    assert(provider.liveLeafManifestAbsolutePaths.forall(_.isAbsolute),
      "resolved leaf manifest paths must be absolute; got " +
        s"${provider.liveLeafManifestAbsolutePaths}")
    assertLiveAddFilesRoundTrip(context)
    // `setup` writes one file per id, and the trigger adds the last one.
    checkAnswer(spark.table(name), (0 until leafPackedFiles).map(Row(_)))
  }

  test("manifest tree round-trips when the table root contains spaces") {
    withTempDir { baseDir =>
      // A table location with a space exercises raw (non-URL-encoded) manifest path handling: the
      // stored relative pointers (`metadata/leaf-<uuid>.parquet`) must resolve back by literal join
      // onto the spaced root, not URI parsing (which would turn the space into %20 or fail).
      val tableRoot = new File(baseDir, "amt table with spaces")
      withTable("amt_spaced_root") {
        val name = "amt_spaced_root"
        createAMTTable(name, checkpointInterval = 2, location = Some(tableRoot.toString))
        withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "1") {
          sql(s"INSERT INTO $name VALUES (1)") // v1: one data file.
          sql(s"INSERT INTO $name VALUES (2)") // v2: interval boundary -> triggers AMT emission.
        }

        val deltaLog = deltaLogForName(name)
        val snapshot = deltaLog.update()
        val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))

        // The table root really does contain a space, and it is not percent-encoded on disk.
        assert(deltaLog.dataPath.toString.contains("amt table with spaces"),
          s"table root must contain a space; got ${deltaLog.dataPath}")
        assert(!deltaLog.dataPath.toString.contains("%20"),
          s"table root must not be URL-encoded; got ${deltaLog.dataPath}")

        // The root pointer is stored table-root-relative (raw).
        val rootPointer = provider.checkpointAction.contentRoot.path
        assert(
          rootPointer == s"${FileNames.AMT_METADATA_DIR_NAME}/${new File(rootPointer).getName}",
          s"contentRoot.path must be table-root-relative; got $rootPointer")
        // The provider re-absolutizes leaf pointers to paths that live under the spaced root and
        // are not percent-encoded.
        provider.liveLeafManifestAbsolutePaths.foreach { leafPath =>
          assert(leafPath.isAbsolute && leafPath.toString.contains("amt table with spaces"),
            s"resolved leaf path must live under the spaced table root; got $leafPath")
          assert(!leafPath.toString.contains("%20"),
            s"resolved leaf path must stay raw, not URL-encoded; got $leafPath")
        }

        // The tree reconstructs end-to-end through the spaced paths.
        val reconstructed = provider.loadActionsForStateReconstruction(spark, deltaLog)
          .getOrElse(fail("AMT provider must contribute reconstructed actions."))
        assert(reconstructed.where("add is not null").count() == 2,
          "Reconstruction from the spaced-path manifest tree must surface both committed files.")
        checkAnswer(spark.table(name), Seq(Row(1), Row(2)))
      }
    }
  }

  test("manifest tree round-trips when the manifest file names contain spaces") {
    withTable("amt_spaced_manifest") {
      val name = "amt_spaced_manifest"
      createAMTTable(name, checkpointInterval = 2)
      sql(s"INSERT INTO $name VALUES (1)") // v1.
      sql(s"INSERT INTO $name VALUES (2)") // v2: triggers a real AMT emission we then override.

      val deltaLog = deltaLogForName(name)
      val base = amtProvider(deltaLog.update())
        .getOrElse(fail("expected AMTCheckpointProvider")).checkpointAction
      val dataPath = deltaLog.dataPath
      val hadoopConf = deltaLog.newDeltaHadoopConf()
      val metadataDir = FileNames.amtMetadataDirPath(dataPath)
      val enc = org.apache.spark.sql.delta.implicits.amtSingleActionEncoder

      // The production writer names manifests `leaf-<uuid>`/`root-<uuid>`, so a normal write never
      // yields a spaced manifest file name. Synthesize a tree whose leaf and root file names
      // contain spaces, storing raw table-root-relative pointers, to prove the pointer round-trips.
      def writeManifest(fileName: String, rows: Seq[AMTSingleAction]): (String, Long) = {
        val file = new Path(metadataDir, fileName)
        val metadata = base.metaData
        val protocol = base.protocol
        val withPartition = AMTPartitionValues.forWrite(
          spark.createDataset(rows)(enc).toDF(), metadata.partitionSchema)
        val df = AMTContentStats.forWrite(withPartition, metadata, protocol)
        Checkpoints.writeAtomicCheckpointParquetFile(
          spark,
          df,
          file,
          hadoopConf,
          useRename = false,
          outputSchema = Some(AMTSingleAction.persistedSchema(metadata, protocol)),
          format = new AMTParquetFileFormat)
        val relative = AMTUtils.relativizeLocation(dataPath.toString, file.toString)
        assert(relative == s"${FileNames.AMT_METADATA_DIR_NAME}/$fileName" &&
          !relative.contains("%20"),
          s"stored pointer must be raw and table-root-relative; got $relative")
        (relative, file.getFileSystem(hadoopConf).getFileStatus(file).getLen)
      }

      val dataAdd = AddFile(path = "part-0.parquet", partitionValues = Map.empty, size = 128L,
        modificationTime = 0L, dataChange = false, stats = s"""{"numRecords":3}""")
      val (leafLoc, leafSize) = writeManifest(
        "leaf with space.parquet",
        Seq(AMTSingleAction.fromAddFile(dataAdd, addedTracking, dataPath)))
      val parentTracking = addedTracking.copy(
        snapshot_id = Some(1L),
        sequence_number = Some(base.version),
        file_sequence_number = Some(base.version),
        first_row_id = Some(0L))
      val leafPointer = DataManifestEntry(
        location = leafLoc,
        file_format = AMTSingleAction.FileFormatParquet,
        tracking = parentTracking,
        record_count = 1L,
        file_size_in_bytes = leafSize,
        manifest_info = emptyManifestInfo.copy(added_files_count = 1))
      val (rootLoc, rootSize) = writeManifest("root with space.parquet", Seq(leafPointer.wrap))
      val checkpoint = updateCheckpointActions(base) {
        case _: ContentRoot =>
          ContentRoot(path = rootLoc, sizeInBytes = rootSize, version = base.version)
      }

      // The synthesized pointers really do carry spaces and are not URL-encoded.
      assert(rootLoc.contains("root with space.parquet") && !rootLoc.contains("%20"))
      assert(leafLoc.contains("leaf with space.parquet") && !leafLoc.contains("%20"))

      val provider = AMTCheckpointProvider.fromCheckpoint(
        spark, deltaLog, checkpoint, manifestCommitVersion = checkpoint.version)
      // The provider resolves the spaced pointers to absolute, raw paths under the table root.
      assert(provider.liveLeafManifestAbsolutePaths.forall(p =>
        p.isAbsolute && p.toString.contains("leaf with space.parquet") &&
          !p.toString.contains("%20")),
        s"resolved leaf paths must stay raw; got ${provider.liveLeafManifestAbsolutePaths}")

      // Reconstruction reads the DATA entry back through the spaced leaf path.
      val reconstructed = provider.loadActionsForStateReconstruction(spark, deltaLog)
        .getOrElse(fail("AMT provider must contribute reconstructed actions."))
      val addPaths = reconstructed.where("add is not null").select("add.path").as[String].collect()
      assert(addPaths.toSeq == Seq("part-0.parquet"),
        s"reconstruction from the spaced-manifest tree must surface the DATA entry; got $addPaths")
    }
  }

  private val eAcute: Char = 0xE9.toChar

  testAcrossAMTCheckpointScenarios(
      "AddFile and DataEntry conversions use correct encoding of Delta and Iceberg specs",
      "amt_data_entry_raw_location")(
      setup = name => {
        val deltaLog = deltaLogForName(name)
        val inTableAbsolute =
          deltaLog.dataPath.toUri.toString + s"/dir/part%20with%25percent(3)${eAcute}.parquet"
        deltaLog.startTransaction().commit(
          Seq(
            // Relative.
            AddFile(
              path = s"dir/part%20with%25percent(1)${eAcute}.parquet",
              partitionValues = Map.empty,
              size = 128L,
              modificationTime = 0L,
              dataChange = true,
              stats = s"""{"numRecords":1}"""),
            // Out-of-root absolute.
            AddFile(
              path = s"file:/other-root/table/part%20with%25percent(2)${eAcute}.parquet",
              partitionValues = Map.empty,
              size = 128L,
              modificationTime = 0L,
              dataChange = true,
              stats = s"""{"numRecords":1}"""),
            // In table root absolute.
            AddFile(
              path = inTableAbsolute,
              partitionValues = Map.empty,
              size = 128L,
              modificationTime = 0L,
              dataChange = true,
              stats = s"""{"numRecords":1}""")),
          DeltaOperations.ManualUpdate)
      }) { context =>
    // According to RFC-2396:
    // %20: whitespace
    // %25: percent sign
    // (: unreserved in RFC-2396 (in contrast to RFC-3986), left literal
    // ): same above
    // e-acute(U+00E9): non-ASCII, left literal
    val expectedRawLocations = Set(
      s"dir/part with%percent(1)${eAcute}.parquet",
      s"file:/other-root/table/part with%percent(2)${eAcute}.parquet",
      s"dir/part with%percent(3)${eAcute}.parquet")
    val expectedDeltaPaths = Set(
      s"dir/part%20with%25percent(1)${eAcute}.parquet",
      s"file:/other-root/table/part%20with%25percent(2)${eAcute}.parquet",
      s"dir/part%20with%25percent(3)${eAcute}.parquet")
    val rootPath = context.checkpoint.contentRoot.getAbsolutePath(context.provider.tableRoot)
    val dataLocations = allowReadWithinDeltaLog {
      spark.read.parquet(rootPath.toString)
        .where(col("content_type") === AMTSingleAction.ContentType.Type.Data)
        .select("location")
        .as[String]
        .collect()
        .toSet
    }
    assert(dataLocations == expectedRawLocations,
      s"AMT DATA locations must be raw; got $dataLocations.")

    val reconstructedPaths = context.provider
      .loadActionsForStateReconstruction(spark, context.postCheckpointSnapshot.deltaLog)
      .getOrElse(fail("AMT provider must contribute reconstructed actions."))
      .where("add is not null")
      .select("add.path")
      .as[String]
      .collect()
      .toSet
    assert(reconstructedPaths == expectedDeltaPaths,
      s"Reconstructed AddFile paths must stay Delta-encoded; got $reconstructedPaths.")
  }

  test("no emission on a vanilla (non-AMT) table") {
    withTable("amt_vanilla") {
      val name = "amt_vanilla"
      sql(
        s"""CREATE TABLE $name (id INT) USING DELTA
           |TBLPROPERTIES ('delta.checkpointInterval' = '2')""".stripMargin)
      sql(s"INSERT INTO $name VALUES (1)")
      sql(s"INSERT INTO $name VALUES (2)") // interval boundary, but no AMT feature.

      val deltaLog = deltaLogForName(name)
      val path = tablePath(name)
      assert(rootFiles(path).isEmpty && leafFiles(path).isEmpty,
        "No AMT artifacts on a vanilla table.")
      assert(checkpointAt(deltaLog, 2).isEmpty, "No Checkpoint action on a vanilla table.")
      assert(amtProvider(deltaLog.update()).isEmpty)
    }
  }

  /** Classic V1/V2 checkpoint parquet files under the table's `_delta_log`. */
  private def classicCheckpointFiles(tableName: String): Seq[File] = {
    val logDir = new File(tablePath(tableName), "_delta_log")
    if (!logDir.exists()) Seq.empty
    else Option(logDir.listFiles()).toSeq.flatten
      .filter(f => f.getName.contains(".checkpoint") && f.getName.endsWith(".parquet"))
  }

  test("deltaLog.checkpoint emits an AMT instead of writing classic checkpoint files") {
    withTable("amt_checkpoint_api") {
      val name = "amt_checkpoint_api"
      // Interval far away so no automatic emission fires; the explicit checkpoint() call below is
      // the only thing that can emit.
      createAMTTable(name, checkpointInterval = 100)
      sql(s"INSERT INTO $name VALUES (1)") // v1.
      sql(s"INSERT INTO $name VALUES (2)") // v2.

      val deltaLog = deltaLogForName(name)
      assert(amtProvider(deltaLog.update()).isEmpty, "No AMT should exist before checkpoint().")

      // On an AMT table, DeltaLog.checkpoint rewrites the manifest tree via a follow-up OPTIMIZE
      // CHECKPOINT commit rather than writing classic checkpoint files.
      deltaLog.checkpoint(deltaLog.update())

      val snapshot = deltaLog.update()
      assert(snapshot.version == 3, "checkpoint() must emit a follow-up commit at v3.")
      val v3Checkpoint = checkpointAt(deltaLog, 3).getOrElse(fail("Expected a Checkpoint at v3."))
      assert(v3Checkpoint.version == 2,
        s"The Checkpoint must describe state as of v2; got ${v3Checkpoint.version}.")
      assert(amtProvider(snapshot).isDefined, "The snapshot must be AMT-backed after checkpoint().")
      assert(classicCheckpointFiles(name).isEmpty,
        "checkpoint() must not write classic checkpoint files on an AMT table.")
    }
  }

  test("an AMT table gets no classic checkpoint across commits and commitLarge") {
    withTable("amt_no_classic") {
      val name = "amt_no_classic"
      // Interval 2 so ordinary commits repeatedly cross the boundary and emit AMTs.
      createAMTTable(name, checkpointInterval = 2)
      // v1-v4, emitting an AMT at each interval boundary along the way.
      (1 to 4).foreach(i => sql(s"INSERT INTO $name VALUES ($i)"))
      sql(s"RESTORE TABLE $name TO VERSION AS OF 1") // commitLarge; emits its own full AMT.

      // The point of this test is the absence of classic checkpoint files: the AMT manifests are on
      // disk and no classic checkpoint is ever written.
      assert((rootFiles(tablePath(name)) ++ leafFiles(tablePath(name))).nonEmpty,
        "AMT manifests must be written.")
      assert(classicCheckpointFiles(name).isEmpty,
        "An AMT table must never accumulate a classic checkpoint file.")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "writeCheckpointFiles rejects an AMT table",
      "amt_write_checkpoint_files_rejected")(
      setup = name => (1 to 3).foreach(i => sql(s"INSERT INTO $name VALUES ($i)")),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (4)"))) { context =>
    val name = context.tableName
    val deltaLog = deltaLogForName(name)
    val snapshot = deltaLog.update()

    // Callers that reach the writer directly bypass the AMT branch of checkpointAndCleanUpDeltaLog,
    // so the writer itself must refuse to write a classic checkpoint.
    val directError = intercept[IllegalStateException] {
      deltaLog.writeCheckpointFiles(snapshot, Some(catalogTableFor(name)))
    }
    assert(directError.getMessage.contains("Cannot write a non-AMT checkpoint"), directError)
    val atVersionError = intercept[IllegalStateException] {
      deltaLog.createCheckpointAtVersion(snapshot.version)
    }
    assert(atVersionError.getMessage.contains("Cannot write a non-AMT checkpoint"), atVersionError)

    assert(classicCheckpointFiles(name).isEmpty,
      "A rejected write must not leave a classic checkpoint file behind.")
    DeltaLog.clearCache()
    checkAnswer(spark.read.table(name), (1 to 4).map(Row(_)))
  }

  test("no emission on a non-interval commit") {
    withTable("amt_non_interval") {
      val name = "amt_non_interval"
      createAMTTable(name, checkpointInterval = 10) // interval far from the versions we write.
      sql(s"INSERT INTO $name VALUES (1)") // v1: 1 % 10 != 0.

      val deltaLog = deltaLogForName(name)
      assert(checkpointAt(deltaLog, 1).isEmpty, "v1 is not an interval boundary; no emission.")
      assert(rootFiles(tablePath(name)).isEmpty,
        "No manifest tree written off an interval boundary.")
      assert(amtProvider(deltaLog.update()).isEmpty)
    }
  }

  testAcrossAMTCheckpointScenarios(
      "leaf cardinality respects AMT_ENTRIES_PER_LEAF",
      "amt_entries_per_leaf",
      sqlConfs = Seq(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "7"))(
      setup = name => appendRowsAsSeparateFiles(name, 20),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (20)"))) { context =>
    assert(context.postCheckpointSnapshot.allFiles.count() == 21,
      s"Expected 21 live files, got ${context.postCheckpointSnapshot.allFiles.count()}.")
    // A full rewrite hash-distributes the 21 files across ceil(21/7)=3 writer partitions and
    // skips any that come up empty, so its leaf count is a data-dependent upper bound. The
    // driver-side incremental spill is deterministic and still packs into exactly 3.
    if (context.scenario.isIncremental) {
      assert(context.provider.leaves.size == 3,
        s"21 files at entriesPerLeaf=7 must pack into 3 leaves; " +
          s"got ${context.provider.leaves.size}.")
    } else {
      assert(context.provider.leaves.size <= 3,
        s"21 files at entriesPerLeaf=7 must pack into at most 3 leaves; " +
          s"got ${context.provider.leaves.size}.")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "new leaf pointers carry manifest sequence numbers and the next unassigned row ID",
      "amt_leaf_tracking",
      sqlConfs = leafPackingConfs)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    val leaves = context.provider.leaves
    assertLeafCount(leaves)
    val expectedFirstRowId =
      AMTWriteHelper.firstRowIdAfter(RowId.extractHighWatermark(context.postCheckpointSnapshot))
    leaves.foreach { leaf =>
      assert(leaf.tracking.sequence_number.contains(context.checkpoint.version))
      assert(leaf.tracking.file_sequence_number.contains(context.checkpoint.version))
      assert(leaf.tracking.first_row_id.contains(expectedFirstRowId))
      val childFirstRowIds = withManifestDataEntries(
        Seq(leaf.toFileStatus(context.provider.tableRoot).getPath.toString)) { entries =>
        entries.select("tracking.first_row_id").collect().map { row =>
          if (row.isNullAt(0)) None else Some(row.getLong(0))
        }
      }
      assert(childFirstRowIds.forall(_.isDefined),
        s"Every entry in ${leaf.location} must carry a first_row_id: $childFirstRowIds")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "full rewrite records each distributed leaf's entry count",
      "amt_leaf_counts",
      deferredScenarios = Seq(AMTCheckpointScenario.DeferredFull),
      sqlConfs = leafPackingConfs)(
      setup = name => {
        // Half the files carry 2 rows and half carry 4, so a leaf's existing_rows_count reflects
        // the summed physical rows of its files rather than just its entry count.
        val filesPerRowGroup = leafPackedFiles / 2
        appendRowsAsSeparateFiles(name, numFiles = filesPerRowGroup, rowsPerFile = 2)
        appendRowsAsSeparateFiles(name, numFiles = filesPerRowGroup, rowsPerFile = 4,
          startId = filesPerRowGroup * 2)
      }) { context =>
    val leaves = context.provider.leaves
    // A full rewrite hash-distributes the live files across ceil(numFiles / entriesPerLeaf)
    // writer partitions and skips any empty ones, so the produced leaf count is an upper bound.
    assert(leaves.size <= expectedLeafCount(leafPackedFiles),
      s"$leafPackedFiles files at $entriesPerLeaf per leaf must pack into at most " +
        s"${expectedLeafCount(leafPackedFiles)} leaves; got ${leaves.size}.")
    val totalLiveFiles = context.postCheckpointSnapshot.allFiles.count()
    val filesPerRowGroup = leafPackedFiles / 2
    val expectedTotalRows = filesPerRowGroup * 2 + filesPerRowGroup * 4
    leaves.foreach { leaf =>
      val mi = leaf.manifest_info
      // The distributed writer flushes files that already lived in the table, so they are EXISTING
      // (not ADDED).
      assert(leaf.record_count > 0L,
        s"A full-rewrite leaf must report a non-zero record_count; got $leaf.")
      assert(mi.existing_files_count.toLong == leaf.record_count,
        s"existing_files_count must equal record_count; got $mi vs ${leaf.record_count}.")
      // A leaf holds a data-dependent mix of 2- and 4-row files (every file has at least 2 rows),
      // so per-leaf existing_rows_count is at least twice its entry count; the exact total is
      // asserted in aggregate below.
      assert(mi.existing_rows_count >= 2 * leaf.record_count,
        s"existing_rows_count must be at least 2x record_count; got $mi vs ${leaf.record_count}.")
      assert(mi.added_rows_count == 0L && mi.deleted_rows_count == 0L &&
        mi.replaced_rows_count == 0L && mi.modified_rows_count == 0L,
        s"A fresh full-rewrite leaf counts only existing rows; got $mi.")
      assert(mi.added_files_count == 0 && mi.deleted_files_count == 0 &&
        mi.replaced_files_count == 0 && mi.modified_files_count == 0,
        s"A fresh full-rewrite leaf counts only existing files; got $mi.")
      val dataSequenceNumbers = withManifestDataEntries(
        Seq(leaf.toFileStatus(context.provider.tableRoot).getPath.toString)) { entries =>
        entries.select("tracking.sequence_number").collect().map(_.getLong(0))
      }
      assert(dataSequenceNumbers.nonEmpty,
        s"A full-rewrite leaf must contain at least one data sequence number; got $leaf.")
      assert(mi.min_sequence_number == dataSequenceNumbers.min,
        s"min_sequence_number must match the leaf's live entries; got $mi vs " +
          s"${dataSequenceNumbers.toSeq}.")
    }
    // Conservation: the per-leaf counts account for every live file and row (a multi-leaf tree
    // keeps no root-resident data entries).
    assert(leaves.map(_.record_count).sum == totalLiveFiles,
      s"Leaf record_counts must sum to $totalLiveFiles; got ${leaves.map(_.record_count)}.")
    assert(leaves.map(_.manifest_info.existing_rows_count).sum == expectedTotalRows,
      s"Leaf existing_rows_counts must sum to $expectedTotalRows; got " +
        s"${leaves.map(_.manifest_info.existing_rows_count)}.")
    assertLiveAddFilesRoundTrip(context)
  }

  /** Parses the `delta.commit.stats` [[CommitStats]] logged for `version`, or fails. */
  private def commitStatsAt(f: => Unit, version: Long): CommitStats = {
    Log4jUsageLogger.track(f)
      .filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
        e.tags.get("opType").contains("delta.commit.stats"))
      .map(e => JsonUtils.fromJson[CommitStats](e.blob))
      .find(_.commitVersion == version)
      .getOrElse(fail(s"No commit stats logged for version $version."))
  }

  /** Commits one SetTransaction and one DomainMetadata so a later checkpoint carries both. */
  private def commitSetTransactionAndDomainMetadata(name: String): Unit = {
    deltaLogForName(name).startTransaction().commit(
      Seq(
        SetTransaction(appId = "amt-metrics-app", version = 1L, lastUpdated = Some(0L)),
        DomainMetadata(domain = "amt.metrics.test", configuration = "{}", removed = false)),
      DeltaOperations.ManualUpdate)
  }

  /** Extracts the single AMT write metrics logged in `events`, or fails. */
  private def amtWriteMetricsFrom(events: Seq[UsageRecord]): SingleAMTWriteMetrics =
    events.filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
        e.tags.get("opType").contains(AMTUsageLogs.CONFLICT_RESOLUTION_ROUND))
      .map(e => JsonUtils.fromJson[AMTMetrics](e.blob))
      .flatMap(_.singleAMTWriteMetrics)
      .headOption
      .getOrElse(fail("No AMT write metrics were logged."))

  /**
   * Asserts `writeMetrics` describes the AMT tree reconstructed from `name`'s latest snapshot.
   */
  private def assertAMTWriteMetrics(
      writeMetrics: SingleAMTWriteMetrics,
      name: String,
      expectedTrigger: AMTTriggerMode,
      expectedIncremental: Boolean,
      expectedNumVersionsSinceLastCheckpoint: Long,
      expectedNumJsonsSinceLastCheckpoint: Long): Unit = {
    val snapshot = deltaLogForName(name).update()
    val provider = amtProvider(snapshot)
      .getOrElse(fail("The checkpoint snapshot should expose an AMT checkpoint provider."))
    assert(writeMetrics.trigger == expectedTrigger.name)
    assert(writeMetrics.incremental == expectedIncremental)
    assert(writeMetrics.materializeDurationMs >= 0L)
    // Tree-shape fields must match the tree the provider reconstructs.
    assert(writeMetrics.numLiveDataEntries == currentLiveDataEntries(snapshot),
      "numLiveDataEntries must equal the live files the tree reconstructs.")
    assert(writeMetrics.numLiveDataEntries > 0L)
    assert(writeMetrics.numTombstoneDataEntries == 0L,
      "an insert-only write produces no tombstones.")
    assert(writeMetrics.numLeaves == provider.liveLeafManifestAbsolutePaths.size.toLong)
    assert(writeMetrics.contentRootSizeInBytes == provider.checkpointAction.contentRoot.sizeInBytes)
    assert(writeMetrics.contentRootSizeInBytes > 0L)
    assert(writeMetrics.checkpointSizeInBytes == provider.effectiveCheckpointSizeInBytes())
    assert(writeMetrics.checkpointSizeInBytes >= writeMetrics.contentRootSizeInBytes)
    assert(writeMetrics.numSetTransactions == 1L)
    // The committed DomainMetadata plus the row-tracking high-watermark domain AMT maintains.
    assert(writeMetrics.numDomainMetadata == 2L)
    // Log-segment context.
    assert(writeMetrics.numVersionsSinceLastCheckpoint == expectedNumVersionsSinceLastCheckpoint)
    assert(
      writeMetrics.numJsonsInSnapshotSinceLastCheckpoint == expectedNumJsonsSinceLastCheckpoint)
    if (expectedNumVersionsSinceLastCheckpoint < 0L) {
      assert(writeMetrics.previousCheckpointSizeInBytes == -1L,
        "the first AMT checkpoint has no previous tree.")
    } else {
      assert(writeMetrics.previousCheckpointSizeInBytes > 0L)
    }
  }

  test("the follow-up OPTIMIZE CHECKPOINT emits round and commit AMT metrics") {
    withTable("amt_commit_stats") {
      val name = "amt_commit_stats"
      createAMTTable(name, checkpointInterval = 2)
      // v1: a SetTransaction and DomainMetadata (so the checkpointed tree carries both); below the
      // interval, so no maintenance.
      commitSetTransactionAndDomainMetadata(name)

      // v2 hits the interval boundary; the AMT is written by the follow-up commit at v3, so the
      // AMT write metrics are emitted by the v3 writer and summarized in its commit stats after
      // that attempt commits successfully.
      val events = Log4jUsageLogger.track {
        sql(s"INSERT INTO $name VALUES (1)")
      }
      val allStats = events.filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
          e.tags.get("opType").contains("delta.commit.stats"))
        .map(e => JsonUtils.fromJson[CommitStats](e.blob))
      val v2Stats = allStats.find(_.commitVersion == 2).getOrElse(fail("No stats for v2."))
      assert(v2Stats.amtCommitStats.isEmpty, "v2 defers the AMT; its stats carry no AMT metrics.")
      val v3Stats = allStats.find(_.commitVersion == 3).getOrElse(fail("No stats for v3."))

      val writeMetrics = amtWriteMetricsFrom(events)
      assert(v3Stats.amtCommitStats.map(_.lastAMTWriteMetrics).contains(writeMetrics),
        "the successful follow-up commit must retain its last AMT write metrics.")
      // The first AMT has no prior tree to build on, so it is a full rewrite with no previous tree.
      // It folds in the three commits before it (create, the action commit, the insert at v2).
      assertAMTWriteMetrics(
        writeMetrics, name,
        expectedTrigger = AMTTriggerMode.CheckpointIntervalFull,
        expectedIncremental = false,
        expectedNumVersionsSinceLastCheckpoint = -1L,
        expectedNumJsonsSinceLastCheckpoint = 3L)
    }
  }

  test("an inline large-commit checkpoint emits round and commit AMT metrics") {
    withTable("amt_inline_commit_stats") {
      val name = "amt_inline_commit_stats"
      // No interval-triggered checkpoints; we drive the first checkpoint explicitly.
      createAMTTable(name, checkpointInterval = Int.MaxValue)
      // A SetTransaction and DomainMetadata, carried into the bootstrap tree and then forward.
      commitSetTransactionAndDomainMetadata(name) // v1
      sql(s"INSERT INTO $name VALUES (1)") // v2
      // Bootstrap a full AMT so the inline write below is an incremental on top of a previous tree.
      commitCheckpoint(deltaLogForName(name), incremental = false) // v3
      val inlineVersion = deltaLogForName(name).update().version + 1 // v4

      // Lowering the large-commit threshold to one action forces the next commit to write its AMT
      // inline, so the AMT write metrics are emitted during that same commit and summarized in its
      // commit stats -- no follow-up OPTIMIZE CHECKPOINT.
      val events = withSQLConf(
          DeltaSQLConf.AMT_LARGE_COMMIT_ACTIONS_COUNT_THRESHOLD_FOR_INLINE_MANIFEST_COMMIT.key
            -> "1") {
        Log4jUsageLogger.track {
          sql(s"INSERT INTO $name VALUES (2)")
        }
      }
      val inlineStats = events.filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
          e.tags.get("opType").contains("delta.commit.stats"))
        .map(e => JsonUtils.fromJson[CommitStats](e.blob))
        .find(_.commitVersion == inlineVersion)
        .getOrElse(fail(s"No commit stats for the inline commit v$inlineVersion."))
      assert(inlineStats.amtCommitStats.nonEmpty,
        "an inline commit writes its AMT in the same commit, so its stats carry AMT metrics.")

      val writeMetrics = amtWriteMetricsFrom(events)
      assert(writeMetrics.incrementalWriteMetrics.isDefined,
        "an incremental write records its detailed shape breakdown.")
      assert(inlineStats.amtCommitStats.map(_.lastAMTWriteMetrics).contains(writeMetrics),
        "the inline commit must retain its AMT write metrics in its commit stats.")
      // An inline write builds on the bootstrap tree (which describes v2), so it is
      // incremental: two table versions ahead, folding in the one commit since that tree.
      assertAMTWriteMetrics(
        writeMetrics, name,
        expectedTrigger = AMTTriggerMode.InlineWithLargeCommitIncremental,
        expectedIncremental = true,
        expectedNumVersionsSinceLastCheckpoint = 2L,
        expectedNumJsonsSinceLastCheckpoint = 1L)
    }
  }

  test("commit stats carry no AMT write metrics when no AMT is emitted") {
    withTable("amt_no_commit_stats") {
      val name = "amt_no_commit_stats"
      createAMTTable(name, checkpointInterval = 100) // interval far away, so v1 emits no AMT.

      val commitStats = commitStatsAt(sql(s"INSERT INTO $name VALUES (1)"), version = 1)

      assert(commitStats.amtCommitStats.isEmpty,
        "Commit stats must not carry AMT write metrics when no AMT is emitted.")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "an emitted AMT populates _last_checkpoint",
      "amt_last_checkpoint",
      sqlConfs = leafPackingConfs :+
        (DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true"),
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    assertLeafCount(context.provider.leaves)
    val deltaLog = context.postCheckpointSnapshot.deltaLog
    val info = deltaLog.readLastCheckpointFile().getOrElse {
      fail("An AMT emission must write _last_checkpoint.")
    }

    // `version` names the tree's content-root version, and `parts` the leaf count.
    assert(info.version == context.checkpoint.contentRoot.version,
      s"Expected content root v${context.checkpoint.contentRoot.version}, got v${info.version}.")
    assert(info.parts.contains(context.provider.leaves.size),
      s"Expected ${context.provider.leaves.size} leaves, got ${info.parts}.")
    assert(info.sizeInBytes.exists(_ > 0L), "The AMT size in bytes must be recorded.")
    // `size` (action count) and `numOfAddFiles` are intentionally unavailable for AMT.
    assert(info.size == -1, s"AMT size must be -1, got ${info.size}.")
    assert(info.numOfAddFiles.isEmpty,
      s"AMT numOfAddFiles must be empty, got ${info.numOfAddFiles}.")

    assert(info.checkpointType == Some(LastCheckpointInfo.CheckpointType.AMT))
    val amt = info.amtCheckpoint.getOrElse {
      fail("_last_checkpoint must carry amtCheckpoint.")
    }
    assert(amt.checkpoint == Some(context.checkpoint))
    val leaves = amt.leaves.getOrElse {
      fail("A Dev AMT checkpoint must include the leaf descriptors for this table.")
    }
    assertLeavesEqual(leaves, context.provider.leaves)
    assert(amt.manifestCommitVersion == context.manifestCommitVersion,
      s"Expected manifest at v${context.manifestCommitVersion}, got v${amt.manifestCommitVersion}.")
  }

  test("_last_checkpoint is not updated when no AMT is emitted") {
    withTable("amt_last_checkpoint_unchanged") {
      val name = "amt_last_checkpoint_unchanged"
      // Interval 3. Emission triggers only when the version distance from the last AMT is an exact
      // positive multiple of the interval, so the timeline is:
      //   v1: below the first boundary  -> no emission
      //   v2: below the first boundary  -> no emission
      //   v3: first boundary            -> deferred AMT recorded at v4, describing v3
      //   v4: OPTIMIZE CHECKPOINT      -> emits an AMT
      //   v5: one past the last AMT    -> no emission (the next boundary is v6)
      createAMTTable(name, checkpointInterval = 3)
      val deltaLog = deltaLogForName(name)

      // -- Before any emission: no pointer at all. --
      sql(s"INSERT INTO $name VALUES (1)")
      sql(s"INSERT INTO $name VALUES (2)")
      assert(deltaLog.update().version == 2, "Neither v1 nor v2 should schedule a follow-up AMT.")
      assert(checkpointAt(deltaLog, 1).isEmpty, "v1 emits no AMT.")
      assert(checkpointAt(deltaLog, 2).isEmpty, "v2 emits no AMT.")
      assert(deltaLog.readLastCheckpointFile().isEmpty,
        "Commits that emit no AMT must not write _last_checkpoint.")

      // -- The boundary commit emits, and the follow-up commit writes the pointer. --
      sql(s"INSERT INTO $name VALUES (3)")
      assert(deltaLog.update().version == 4, "The v3 boundary defers its AMT to v4.")
      val afterEmission = deltaLog.readLastCheckpointFile().getOrElse {
        fail("The deferred AMT must write _last_checkpoint.")
      }
      assert(afterEmission.version == 3, "The tree describes state as of the v3 boundary.")
      assert(afterEmission.amtCheckpoint.map(_.manifestCommitVersion) == Some(4L),
        "The manifest commit version should be v4.")

      // -- A later commit that emits nothing must leave the existing pointer untouched. --
      sql(s"INSERT INTO $name VALUES (4)")
      assert(deltaLog.update().version == 5, "v5 should not schedule a follow-up AMT.")
      assert(checkpointAt(deltaLog, 5).isEmpty, "v5 emits no AMT.")
      val afterNonAMTCommit = deltaLog.readLastCheckpointFile().getOrElse {
        fail("_last_checkpoint must survive commits that emit no AMT.")
      }
      assert(afterNonAMTCommit == afterEmission,
        "A non-AMT commit must not modify _last_checkpoint.")
    }
  }

  /** Writes `rows` to a new root manifest of `deltaLog`, returning its path and cached rows. */
  private def writeManifest(
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      rows: Seq[AMTSingleAction],
      onDriver: Boolean,
      cacheRows: Boolean = true): (Path, Option[AMTRows]) =
    withSQLConf(DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER.key -> onDriver.toString) {
      val file = FileNames.newAMTRootManifestFile(FileNames.amtMetadataDirPath(deltaLog.dataPath))
      file -> AMTWriteHelper.writeAMTParquet(spark, deltaLog.newDeltaHadoopConf(), file,
        snapshot.metadata, snapshot.protocol, rows, cacheRows = cacheRows).cachedRows
    }

  /** The rows of a manifest file, in file order: an entry's position is part of the manifest. */
  private def manifestFileRows(file: Path): Seq[Row] =
    allowReadWithinDeltaLog(spark.read.parquet(file.toString).collect().toSeq)

  /** How many writers Parquet's memory manager holds; a writer leaves it when it closes. */
  private def parquetWritersInMemoryManager: Int = {
    val writerList = classOf[MemoryManager].getDeclaredMethod("getWriterList")
    writerList.setAccessible(true)
    Option(ParquetOutputFormat.getMemoryManager)
      .map(writerList.invoke(_).asInstanceOf[JavaMap[_, _]].size).getOrElse(0)
  }

  /**
   * Writes `rows` on the driver to `file` through [[FailingWriteFileSystem]], whose next `failures`
   * files fail with `failure` at `failurePoint`.
   */
  private def writeThroughFailingStorage(
      file: Path,
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      rows: Seq[AMTSingleAction],
      cacheRows: Boolean,
      failures: Int,
      failure: String => IOException = new IOException(_),
      failDeletes: Boolean = false,
      deleteFailure: String => IOException = new IOException(_),
      failurePoint: String = "flush"): Unit = {
    val hadoopConf = deltaLog.newDeltaHadoopConf()
    hadoopConf.set(
      s"fs.${FailingWriteFileSystem.scheme}.impl", classOf[FailingWriteFileSystem].getName)
    hadoopConf.setBoolean(s"fs.${FailingWriteFileSystem.scheme}.impl.disable.cache", true)
    hadoopConf.setBoolean(FailingWriteFileSystem.failDeletesConf, failDeletes)
    hadoopConf.set(FailingWriteFileSystem.failurePointConf, failurePoint)
    FailingWriteFileSystem.taskAttempts.set(Vector.empty)
    FailingWriteFileSystem.remainingFailures.set(failures)
    FailingWriteFileSystem.failure.set(failure)
    FailingWriteFileSystem.deleteFailure.set(deleteFailure)
    try {
      withSQLConf(DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER.key -> "true") {
        AMTWriteHelper.writeAMTParquet(spark, hadoopConf,
          new Path(FailingWriteFileSystem.scheme, null, file.toUri.getPath),
          snapshot.metadata, snapshot.protocol, rows, cacheRows = cacheRows)
      }
    } finally {
      FailingWriteFileSystem.remainingFailures.set(0)
      FailingWriteFileSystem.failure.set(new IOException(_))
      FailingWriteFileSystem.deleteFailure.set(new IOException(_))
      FailingWriteFileSystem.failedStreams.getAndSet(Vector.empty).foreach(_.close())
    }
  }

  /** `adds` as the manifest rows of ADDED data entries. */
  private def dataEntryRows(deltaLog: DeltaLog, adds: Seq[AddFile]): Seq[AMTSingleAction] =
    adds.map(DataEntry.fromAddFile(_, AMTWriteHelper.addedTrackingForDataEntry(), deltaLog.dataPath)
      .wrap)

  test("a manifest written on the driver is the one a Spark job writes") {
    withAllTypesTable("amt_driver_manifest") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_driver_manifest", numFiles = leafPackedFiles, columnExprs = allTypesTableColumnExprs)
      commitCheckpoint(deltaLog, incremental = false)
      val snapshot = deltaLog.update()
      val leaves = amtProvider(snapshot).getOrElse(fail("expected an AMT-backed snapshot")).leaves
      val add = liveAddFiles(snapshot).head
      def physicalName(column: String): String =
        DeltaColumnMapping.getPhysicalName(snapshot.metadata.schema(column))
      val rows = leaves.map(_.wrap) ++ dataEntryRows(deltaLog, Seq(
        add,
        add.copy(path = "no-column-stats.parquet", stats = """{"numRecords":1}"""),
        add.copy(path = "null-partitions.parquet",
          partitionValues = add.partitionValues.map { case (name, _) => name -> null }),
        add.copy(path = "missing-partition-value.parquet",
          partitionValues = add.partitionValues - physicalName("p_int")),
        add.copy(path = "local-timestamp-partition.parquet", partitionValues =
          add.partitionValues + (physicalName("p_ts") -> "2026-07-25 01:02:03.456")),
        add.copy(path = "dv.parquet", tags = Map("tag" -> "value"), deletionVector =
          DeletionVectorDescriptor.onDiskWithAbsolutePath(
            path = "file:/tmp/dvs/dv.bin", sizeInBytes = 40, cardinality = 2L, offset = Some(1)))))

      def footerSchema(file: Path): String = ParquetFileReader
        .readFooter(deltaLog.newDeltaHadoopConf(), file, ParquetMetadataConverter.NO_FILTER)
        .getFileMetaData.getSchema.toString
      // The timestamp partition value has no zone, so it is read in this session time zone, which
      // is not the JVM default.
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
        for (cacheRows <- Seq(true, false)) {
          val (jobFile, jobRows) =
            writeManifest(deltaLog, snapshot, rows, onDriver = false, cacheRows)
          val (driverFile, driverRows) =
            writeManifest(deltaLog, snapshot, rows, onDriver = true, cacheRows)
          assert(footerSchema(driverFile) == footerSchema(jobFile))
          assert(manifestFileRows(driverFile) == manifestFileRows(jobFile))
          assert(driverRows == jobRows)
        }
      }
    }
  }

  test("encoded leaf entries match decoded fields, footer IDs and counts for every status") {
    val name = "amt_carried_leaf_entries"
    withAllTypesTable(name) { deltaLog =>
      appendRowsAsSeparateFiles(name, numFiles = 1, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val add = liveAddFiles(snapshot).head
      val variants = Seq(
        add,
        add.copy(path = "no-column-stats.parquet", stats = """{"numRecords":1}"""),
        add.copy(path = "null-partitions.parquet",
          partitionValues = add.partitionValues.map { case (column, _) => column -> null }),
        add.copy(path = "dv.parquet", tags = Map("tag" -> "value"), deletionVector =
          DeletionVectorDescriptor.onDiskWithAbsolutePath(
            path = "file:/tmp/dvs/dv.bin", sizeInBytes = 40, cardinality = 2L, offset = Some(1))))
      val statuses = Seq(Tracking.Status.Added, Tracking.Status.Existing,
        Tracking.Status.Deleted, Tracking.Status.Modified)
      val carriedEntries = variants.zipWithIndex.map { case (file, index) =>
        DataEntry.fromAddFile(file, AMTWriteHelper.existingTrackingForDataEntry(),
          deltaLog.dataPath).copy(
          tracking = Tracking(statuses(index), Some(7L), Some(8L),
            if (index == 0) None else if (index == 2) Some(1L) else Some(index + 2L),
            if (index == 0) None else Some(index + 12L), Some(index * 100L), None, None),
          spec_id = Some(3), sort_order_id = Some(5), key_metadata = Some(Array[Byte](1, 2)),
          split_offsets = Some(Seq(0L, 10L))
        )
      }
      val newEntries = Seq(carriedEntries.head.copy(
        location = "new-file.parquet",
        tracking = Tracking(Tracking.Status.Replaced, Some(19L), Some(20L), None, None,
          Some(1000L), Some(Array[Byte](5)), Some(Array[Byte](6)))))
      val (_, encodedEntries) = writeManifest(deltaLog, snapshot, carriedEntries.map(_.wrap),
        onDriver = true)
      val referenceEntries = AMTCheckpointProvider.decodeRootDataRows(
        spark, encodedEntries.get, snapshot.metadata, snapshot.protocol)
      val leafTracking = AMTWriteHelper.NewLeafTracking(23L, 29L, 2000L)
      val hadoopConf = deltaLog.newDeltaHadoopConf()
      val metadataDir = FileNames.amtMetadataDirPath(deltaLog.dataPath)
      val fs = metadataDir.getFileSystem(hadoopConf)
      def writeLeaf(entries: Seq[DataEntry], encoded: Option[AMTRows]): DataManifestEntry =
        AMTWriteHelper.writeLeaf(spark, fs, hadoopConf, deltaLog.dataPath, metadataDir,
          snapshot.metadata, snapshot.protocol, leafTracking, entries, encoded)
      def path(leaf: DataManifestEntry): Path = new Path(deltaLog.dataPath, leaf.location)
      def footer(leaf: DataManifestEntry): String = ParquetFileReader
        .readFooter(hadoopConf, path(leaf), ParquetMetadataConverter.NO_FILTER)
        .getFileMetaData.getSchema.toString
      for (onDriver <- Seq(true, false)) {
        withSQLConf(DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER.key -> onDriver.toString) {
          val reference = writeLeaf(referenceEntries ++ newEntries, None)
          val carried = writeLeaf(newEntries, encodedEntries)
          val actualRows = manifestFileRows(path(carried))
          assert(actualRows.sortBy(_.getAs[String]("location")) ===
            manifestFileRows(path(reference)).sortBy(_.getAs[String]("location")))
          assert(footer(carried) === footer(reference))
          assert(carried.tracking === reference.tracking)
          assert(carried.record_count === reference.record_count)
          assert(carried.manifest_info === reference.manifest_info)
          assert(carried.manifest_info.added_files_count === 1)
          assert(carried.manifest_info.existing_files_count === 1)
          assert(carried.manifest_info.deleted_files_count === 1)
          assert(carried.manifest_info.modified_files_count === 1)
          assert(carried.manifest_info.replaced_files_count === 1)
          assert(carried.manifest_info.min_sequence_number === 3L)
        }
      }
    }
  }

  test("an encoded leaf entry without first_row_id fails before creating a leaf file") {
    val name = "amt_leaf_missing_row_id"
    withTable(name) {
      createAMTTable(name)
      val deltaLog = deltaLogForName(name)
      val snapshot = deltaLog.update()
      val missingIdEntry = DataEntry(
        location = "missing-row-id.parquet",
        file_format = AMTSingleAction.FileFormatParquet,
        tracking = AMTWriteHelper.existingTrackingForDataEntry(),
        record_count = 1L,
        file_size_in_bytes = 100L)
      val (_, encodedEntries) = writeManifest(deltaLog, snapshot, Seq(missingIdEntry.wrap),
        onDriver = true)
      val hadoopConf = deltaLog.newDeltaHadoopConf()
      val metadataDir = FileNames.amtMetadataDirPath(deltaLog.dataPath)
      val fs = metadataDir.getFileSystem(hadoopConf)
      val leafTracking = AMTWriteHelper.NewLeafTracking(snapshot.version, snapshot.version, 0L)
      val filesBefore = fs.listStatus(metadataDir).map(_.getPath).toSet
      val error = intercept[SparkException] {
        AMTWriteHelper.writeLeaf(spark, fs, hadoopConf, deltaLog.dataPath, metadataDir,
          snapshot.metadata, snapshot.protocol, leafTracking, Seq.empty, encodedEntries)
      }
      checkError(
        exception = error,
        condition = "INTERNAL_ERROR",
        sqlState = "XX000",
        parameters = Map("message" ->
          ("Cannot write AMT leaf entry without a materialized first_row_id: " +
            s"${missingIdEntry.location}.")))
      assert(fs.listStatus(metadataDir).map(_.getPath).toSet === filesBefore)
    }
  }

  test("a manifest written on the driver runs no Spark job") {
    withAllTypesTable("amt_driver_manifest_jobs") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_driver_manifest_jobs", numFiles = 2, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val rows = dataEntryRows(deltaLog, liveAddFiles(snapshot))
      def numJobs(onDriver: Boolean): Int = countSparkJobs(spark.sparkContext, {
        writeManifest(deltaLog, snapshot, rows, onDriver)
      })
      assert(numJobs(onDriver = false) > 0)
      assert(numJobs(onDriver = true) == 0)
    }
  }

  test("a conversion error fails a driver manifest write and leaves no file") {
    withAllTypesTable("amt_driver_manifest_failure") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_driver_manifest_failure", numFiles = 1, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val add = liveAddFiles(snapshot).head
      val pInt = DeltaColumnMapping.getPhysicalName(snapshot.metadata.schema("p_int"))
      val rows = dataEntryRows(deltaLog, Seq(
        add, add.copy(path = "bad.parquet", partitionValues = add.partitionValues + (pInt -> "x"))))
      val hadoopConf = deltaLog.newDeltaHadoopConf()
      val file = FileNames.newAMTRootManifestFile(FileNames.amtMetadataDirPath(deltaLog.dataPath))
      val error = withSQLConf(DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER.key -> "true") {
        intercept[SparkNumberFormatException] {
          AMTWriteHelper.writeAMTParquet(
            spark, hadoopConf, file, snapshot.metadata, snapshot.protocol, rows)
        }
      }
      checkError(
        exception = error,
        condition = "CAST_INVALID_INPUT",
        sqlState = "22018",
        parameters = Map(
          "expression" -> "'x'",
          "sourceType" -> "\"STRING\"",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\"",
          "targetType" -> "\"INT\""),
        context = ExpectedContext("", -1, -1))
      assert(!file.getFileSystem(hadoopConf).exists(file))
    }
  }

  test("a driver manifest write retries storage failures with all of its rows") {
    val name = "amt_driver_manifest_retry"
    withTable(name) {
      createAMTTable(name)
      appendRowsAsSeparateFiles(name, numFiles = 3)
      val deltaLog = deltaLogForName(name)
      val snapshot = deltaLog.update()
      val rows = dataEntryRows(deltaLog, liveAddFiles(snapshot))
      val (expectedFile, _) = writeManifest(deltaLog, snapshot, rows, onDriver = true)
      val expectedRows = manifestFileRows(expectedFile)
      val writersBefore = parquetWritersInMemoryManager
      var previousJobId: Option[String] = None
      def checkRetries(): Unit = {
        val cases = Seq(
          ("flush", true), ("flush", false), ("initialize", false), ("header", false))
        for ((failurePoint, cacheRows) <- cases) {
          val file = FileNames.newAMTRootManifestFile(
            FileNames.amtMetadataDirPath(deltaLog.dataPath))
          val failures = if (failurePoint == "flush") 2 else 1
          FailingWriteFileSystem.injectedFailures.set(0)
          def retryWrite(): Unit =
            writeThroughFailingStorage(file, deltaLog, snapshot, rows, cacheRows, failures,
              failurePoint = failurePoint)
          retryWrite()
          assert(FailingWriteFileSystem.injectedFailures.get == failures)
          assert(parquetWritersInMemoryManager == writersBefore)
          assert(manifestFileRows(file) == expectedRows)
          val attempts = FailingWriteFileSystem.taskAttempts.get()
          val expectedAttempts = if (failurePoint == "initialize") Seq(1) else 0 to failures
          assert(attempts.map(_.getId) == expectedAttempts)
          assert(attempts.map(_.getTaskID).distinct.size == 1)
          val jobId = attempts.head.getJobID
          assert(jobId.getJtIdentifier.startsWith("amt-"))
          assert(!previousJobId.contains(jobId.toString))
          previousJobId = Some(jobId.toString)
        }
      }
      checkRetries()
    }
  }

  test("a driver manifest write preserves its first I/O failure after retries") {
    withAllTypesTable("amt_driver_manifest_retries_exhausted") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_driver_manifest_retries_exhausted", numFiles = 1,
        columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val rows = dataEntryRows(deltaLog, liveAddFiles(snapshot))
      for ((failDeletes, reuseFailure) <- Seq((true, false), (false, false), (false, true))) {
        val file = FileNames.newAMTRootManifestFile(FileNames.amtMetadataDirPath(deltaLog.dataPath))
        val firstFailure = new IOException(FailingWriteFileSystem.failureMessage)
        val writeFailures = if (reuseFailure) Seq.fill(3)(firstFailure) else Seq(
          firstFailure,
          new IOException("Second write failure"),
          new IOException("Third write failure"))
        val failures = writeFailures.iterator
        FailingWriteFileSystem.injectedFailures.set(0)
        val error = intercept[IOException] {
          writeThroughFailingStorage(file, deltaLog, snapshot, rows, cacheRows = false,
            failures = 3, failure = _ => failures.next(), failDeletes = failDeletes)
        }
        withClue(s"failDeletes=$failDeletes, reuseFailure=$reuseFailure: ") {
          assert(error eq firstFailure, s"Original failure replaced by $error")
          if (failDeletes) {
            assert(FailingWriteFileSystem.injectedFailures.get == 1)
            assert(error.getSuppressed.exists(
              _.getMessage == FailingWriteFileSystem.deleteFailureMessage))
            assert(error.getSuppressed.count(_.isInstanceOf[FileAlreadyExistsException]) == 2)
          } else {
            assert(FailingWriteFileSystem.injectedFailures.get == 3)
            val expected = if (reuseFailure) Seq.empty else writeFailures.tail
            assert(error.getSuppressed.toSeq == expected)
          }
          val fs = file.getFileSystem(deltaLog.newDeltaHadoopConf())
          assert(fs.exists(file) == failDeletes)
          fs.delete(file, false)
        }
      }
    }
  }

  test("a driver manifest write retries a socket timeout but not an interrupt") {
    withAllTypesTable("amt_driver_manifest_interrupt") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_driver_manifest_interrupt", numFiles = 1, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val rows = dataEntryRows(deltaLog, liveAddFiles(snapshot))
      val metadataDir = FileNames.amtMetadataDirPath(deltaLog.dataPath)

      val timedOutFile = FileNames.newAMTRootManifestFile(metadataDir)
      FailingWriteFileSystem.injectedFailures.set(0)
      writeThroughFailingStorage(timedOutFile, deltaLog, snapshot, rows, cacheRows = false,
        failures = 1, failure = new SocketTimeoutException(_))
      assert(FailingWriteFileSystem.injectedFailures.get == 1)
      assert(manifestFileRows(timedOutFile).size == rows.size)

      for (priorFailures <- Seq(0, 1); interruptThread <- Seq(false, true)) {
        val file = FileNames.newAMTRootManifestFile(metadataDir)
        val interrupt = if (interruptThread) {
          new IOException("Interrupted write")
        } else {
          new InterruptedIOException("Interrupted write")
        }
        val failures = Iterator.fill(priorFailures)(new IOException("Earlier write failure")) ++
          Iterator(interrupt)
        FailingWriteFileSystem.injectedFailures.set(0)
        try {
          val error = intercept[IOException] {
            writeThroughFailingStorage(file, deltaLog, snapshot, rows, cacheRows = false,
              failures = 3, failure = _ => {
                val failure = failures.next()
                if (interruptThread && (failure eq interrupt)) Thread.currentThread().interrupt()
                failure
              })
          }
          assert(error eq interrupt)
        } finally {
          Thread.interrupted()
        }
        assert(FailingWriteFileSystem.injectedFailures.get == priorFailures + 1)
        assert(!file.getFileSystem(deltaLog.newDeltaHadoopConf()).exists(file))
      }

      // An interrupt thrown by the cleanup of a failed attempt ends the write too, although it
      // leaves no interrupt flag on the thread.
      val cleanupFile = FileNames.newAMTRootManifestFile(metadataDir)
      FailingWriteFileSystem.injectedFailures.set(0)
      val error = intercept[IOException] {
        writeThroughFailingStorage(cleanupFile, deltaLog, snapshot, rows, cacheRows = false,
          failures = 3, failDeletes = true, deleteFailure = new InterruptedIOException(_))
      }
      assert(error.getMessage == FailingWriteFileSystem.failureMessage)
      assert(error.getSuppressed.exists(_.isInstanceOf[InterruptedIOException]))
      assert(FailingWriteFileSystem.injectedFailures.get == 1)
      cleanupFile.getFileSystem(deltaLog.newDeltaHadoopConf()).delete(cleanupFile, false)
    }
  }

  testAcrossAMTCheckpointScenarios(
      "manifests written in a Spark job reconstruct the checkpoint",
      "amt_job_manifest_checkpoint",
      sqlConfs = leafPackingConfs :+ (DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER.key -> "false"))(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(s"INSERT INTO $name VALUES (100)"))
      ) { context =>
    assertLiveAddFilesRoundTrip(context)
  }

  /** An ADDED tracking envelope with no lineage/sequence numbers, matching the AMT writer. */
  private def addedTracking: Tracking = Tracking(
    status = Tracking.Status.Added,
    snapshot_id = None,
    modified_snapshot_id = None,
    sequence_number = None,
    file_sequence_number = None,
    first_row_id = None,
    deleted_positions = None,
    replaced_positions = None)

  /** A zeroed [[ManifestInfo]]; tests set only the counts they assert on via `copy`. */
  private def emptyManifestInfo: ManifestInfo = ManifestInfo(
    format_version = AMTSingleAction.FormatVersionV4,
    added_files_count = 0,
    existing_files_count = 0,
    deleted_files_count = 0,
    replaced_files_count = 0,
    modified_files_count = 0,
    added_rows_count = 0L,
    existing_rows_count = 0L,
    deleted_rows_count = 0L,
    replaced_rows_count = 0L,
    modified_rows_count = 0L,
    min_sequence_number = 0L,
    dv = None)
}

/**
 * A local file system that fails initialization, header creation, or buffered-data flush.
 */
class FailingWriteFileSystem extends RawLocalFileSystem {
  override def getScheme: String = FailingWriteFileSystem.scheme
  override def getUri: URI = FailingWriteFileSystem.uri

  override def initialize(uri: URI, conf: Configuration): Unit = {
    super.initialize(uri, conf)
    if (conf.get(FailingWriteFileSystem.failurePointConf) == "initialize" &&
        FailingWriteFileSystem.failNextFile()) {
      FailingWriteFileSystem.failWrite()
    }
  }

  override def create(
      path: Path,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val attemptId = TaskAttemptID.forName(getConf.get("mapreduce.task.attempt.id"))
    assert(attemptId.getJobID.toString == getConf.get("mapreduce.job.id"))
    assert(attemptId.getTaskID.toString == getConf.get("mapreduce.task.id"))
    FailingWriteFileSystem.taskAttempts.getAndUpdate(_ :+ attemptId)
    val out = super.create(path, overwrite, bufferSize, replication, blockSize, progress)
    if (getConf.get(FailingWriteFileSystem.failurePointConf) != "initialize" &&
        FailingWriteFileSystem.failNextFile()) {
      // A failed writer or constructor can leave its storage stream open.
      FailingWriteFileSystem.failedStreams.getAndUpdate(_ :+ out)
      val threshold = if (getConf.get(FailingWriteFileSystem.failurePointConf) == "header") {
        0
      } else {
        4
      }
      new FSDataOutputStream(new FailingWriteFileSystem.FailingStream(out, threshold), null)
    } else {
      out
    }
  }

  override def delete(path: Path, recursive: Boolean): Boolean = {
    if (getConf.getBoolean(FailingWriteFileSystem.failDeletesConf, false)) {
      throw FailingWriteFileSystem.deleteFailure.get()(FailingWriteFileSystem.deleteFailureMessage)
    }
    super.delete(path, recursive)
  }

}

object FailingWriteFileSystem {
  val scheme = "failing-write"
  val uri: URI = URI.create(s"$scheme:///")
  val failureMessage = "Injected write failure"
  val deleteFailureMessage = "Injected delete failure"
  val failDeletesConf = s"fs.$scheme.failDeletes"
  val failurePointConf = s"fs.$scheme.failurePoint"
  val taskAttempts = new AtomicReference(Vector.empty[TaskAttemptID])
  val failedStreams = new AtomicReference(Vector.empty[OutputStream])
  val remainingFailures = new AtomicInteger(0)
  val injectedFailures = new AtomicInteger(0)
  val failure = new AtomicReference[String => IOException](new IOException(_))
  val deleteFailure = new AtomicReference[String => IOException](new IOException(_))

  private def failNextFile(): Boolean =
    remainingFailures.getAndUpdate(n => math.max(n - 1, 0)) > 0

  private def failWrite(): Nothing = {
    injectedFailures.incrementAndGet()
    throw failure.get()(failureMessage)
  }

  private class FailingStream(out: OutputStream, threshold: Int) extends FilterOutputStream(out) {
    private var written = 0L
    private var failed = false

    override def write(b: Int): Unit = {
      count(1)
      out.write(b)
    }

    override def write(b: Array[Byte], off: Int, len: Int): Unit = {
      count(len)
      out.write(b, off, len)
    }

    private def count(len: Int): Unit = {
      written += len
      if (!failed && written > threshold) {
        failed = true
        failWrite()
      }
    }
  }
}

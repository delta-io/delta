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

import java.nio.file.Files
import java.util.{Collections, Optional}

import scala.jdk.CollectionConverters._

import io.delta.kernel.{Operation, TableManager}
import io.delta.kernel.Snapshot.ChecksumWriteMode
import io.delta.kernel.data.Row
import io.delta.kernel.defaults.utils.WriteUtils
import io.delta.kernel.internal.actions.{AddFile, DeletionVectorDescriptor, SingleAction}
import io.delta.kernel.internal.checksum.ChecksumReader
import io.delta.kernel.internal.tablefeatures.TableFeatures.DELETION_VECTORS_RW_FEATURE
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.internal.util.VectorUtils
import io.delta.kernel.utils.{CloseableIterable, FileStatus}
import io.delta.kernel.utils.CloseableIterable.inMemoryIterable

import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.funsuite.AnyFunSuite

class DeletedRecordCountsHistogramRecoverySuite extends AnyFunSuite with WriteUtils
    with LogReplayBaseSuite {
  private val histogramField = "deletedRecordCountsHistogramOpt"
  private val dvProperties = Map("delta.enableDeletionVectors" -> "true")
  private val plain = file("plain.parquet")
  private val baseDv = file("base-dv.parquet", Some(9L))
  private val newDv = file("new-dv.parquet", Some(10L))

  private def file(name: String, cardinality: Option[Long] = None): AddFile =
    new AddFile(AddFile.createAddFileRowWithStatsJson(
      name,
      VectorUtils.stringStringMapValue(Collections.emptyMap[String, String]()),
      100L,
      0L,
      true,
      Optional.ofNullable(cardinality.map(n =>
        new DeletionVectorDescriptor("p", s"file:/dv-$name.bin", Optional.empty(), 32, n)).orNull),
      Optional.empty(),
      Optional.empty(),
      Optional.empty(),
      Optional.of("""{"numRecords":1000,"tightBounds":false}""")))

  private def actions(files: Seq[AddFile]): CloseableIterable[Row] =
    inMemoryIterable(toCloseableIterator(
      files.iterator.map(file => SingleAction.createAddFileSingleAction(file.toRow)).asJava))

  private def checkRecovery(
      baseFiles: Seq[AddFile],
      expected: Option[Seq[Long]],
      baseSupportsDvs: Boolean = true,
      retainAllFiles: Boolean = false,
      retainDvTotals: Boolean = false): Unit = {
    withTempDirAndMetricsEngine { (path, engine) =>
      val create = TableManager.buildCreateTableTransaction(path, testSchema, "test")
        .withTableProperties((if (baseSupportsDvs) dvProperties else Map.empty[String, String])
          .asJava)
        .build(engine)
      val base = create.commit(engine, actions(baseFiles)).getPostCommitSnapshot.get()
      val mode = if (retainAllFiles) ChecksumWriteMode.FULL else ChecksumWriteMode.SIMPLE
      base.writeChecksum(engine, mode)

      val baseCrcPath = buildCrcPath(path, 0)
      val crcJson = OBJ_MAPPER.readTree(Files.readAllBytes(baseCrcPath)).asInstanceOf[ObjectNode]
      crcJson.remove(histogramField)
      if (!retainDvTotals) {
        crcJson.remove("numDeletedRecordsOpt")
        crcJson.remove("numDeletionVectorsOpt")
      }
      engine.getFileSystemClient.delete(baseCrcPath.toString)
      Files.write(baseCrcPath, OBJ_MAPPER.writeValueAsBytes(crcJson))
      val baseCrc = ChecksumReader.tryReadChecksumFile(
        engine,
        FileStatus.of(baseCrcPath.toString)).get()
      assert(!baseCrc.getDeletedRecordCountsHistogram.isPresent)
      assert(baseCrc.getAllFiles.isPresent === retainAllFiles)
      assert(baseCrc.getNumDeletedRecords.isPresent === retainDvTotals)
      assert(baseCrc.getProtocol.supportsFeature(DELETION_VECTORS_RW_FEATURE) === baseSupportsDvs)

      val append = TableManager.loadSnapshot(path).build(engine)
        .buildUpdateTableTransaction("test", Operation.WRITE)
        .withTablePropertiesAdded(dvProperties.asJava)
        .build(engine)
      engine.resetMetrics()
      append.commit(engine, actions(Seq(newDv))).getPostCommitSnapshot.get()
        .writeChecksum(engine, ChecksumWriteMode.SIMPLE)
      assertMetrics(engine, Nil, Nil, expChecksumReadSet = Nil)

      val crc = ChecksumReader.tryReadChecksumFile(
        engine,
        FileStatus.of(buildCrcPath(path, 1).toString)).get()
      assert(crc.getDeletedRecordCountsHistogram.toScala.map(_.getCounts.toSeq) ===
        expected.map(_.padTo(10, 0L)))
    }
  }

  test("SIMPLE CRC recovers the histogram from allFiles and applies the append delta") {
    checkRecovery(Seq(plain, baseDv), Some(Seq(1L, 1L, 1L)), retainAllFiles = true)
  }

  test("SIMPLE CRC recovers the histogram from an empty base without DV totals") {
    checkRecovery(Nil, Some(Seq(0L, 0L, 1L)))
  }

  test("SIMPLE CRC recovers the histogram when the base protocol lacks DV support") {
    checkRecovery(Seq(plain), Some(Seq(1L, 0L, 1L)), baseSupportsDvs = false)
  }

  test("SIMPLE CRC recovers the histogram from a zero deleted record count") {
    checkRecovery(Seq(plain), Some(Seq(1L, 0L, 1L)), retainDvTotals = true)
  }

  for (retainDvTotals <- Seq(false, true)) {
    test(s"SIMPLE CRC omits an unrecoverable histogram (retainDvTotals=$retainDvTotals)") {
      checkRecovery(Seq(baseDv), None, retainDvTotals = retainDvTotals)
    }
  }
}

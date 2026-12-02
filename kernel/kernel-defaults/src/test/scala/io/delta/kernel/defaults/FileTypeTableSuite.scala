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

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.collection.JavaConverters._
import scala.collection.immutable.Seq

import io.delta.kernel.defaults.utils.WriteUtils
import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.expressions.{Column, Literal, Predicate}
import io.delta.kernel.internal.actions.{Protocol => KernelProtocol}
import io.delta.kernel.internal.util.SchemaUtils
import io.delta.kernel.types._

import org.scalatest.funsuite.AnyFunSuite

/** End-to-end tests for tables with columns of the `file` data type. */
class FileTypeTableSuite extends AnyFunSuite with WriteUtils {

  private val file = FileType.FILE

  /** Schemas that contain a `file` column at various positions. */
  private val fileSchemas: Seq[(String, StructType)] = Seq(
    "top-level" -> new StructType().add("id", IntegerType.INTEGER).add("f", file),
    "nested in a struct" -> new StructType()
      .add("id", IntegerType.INTEGER)
      .add("s", new StructType().add("inner", file, false)),
    "multiple columns" -> new StructType().add("f1", file).add("f2", file, false),
    "array element" -> new StructType().add("files", new ArrayType(file, true)),
    "map value" -> new StructType()
      .add("files", new MapType(StringType.STRING, file, true)))

  private def protocolOfCommit(tablePath: String, version: Long): KernelProtocol = {
    val protocolRow = getProtocolActionFromCommit(defaultEngine, tablePath, version)
    assert(protocolRow.isDefined, s"no protocol action in commit $version")
    KernelProtocol.fromRow(protocolRow.get)
  }

  private def assertFileTypePreviewEnabled(protocol: KernelProtocol): Unit = {
    assert(protocol.getMinReaderVersion === 3)
    assert(protocol.getMinWriterVersion === 7)
    assert(protocol.getReaderFeatures.contains("fileType-preview"))
    assert(protocol.getWriterFeatures.contains("fileType-preview"))
    // The stable feature name is never written by Kernel while the RFC is proposed.
    assert(!protocol.getReaderFeatures.contains("fileType"))
    assert(!protocol.getWriterFeatures.contains("fileType"))
  }

  fileSchemas.foreach { case (desc, schema) =>
    test(s"create table with a file column ($desc) enables fileType-preview") {
      withTempDirAndEngine { (tablePath, engine) =>
        createEmptyTable(engine, tablePath, schema)
        assertFileTypePreviewEnabled(protocolOfCommit(tablePath, 0))

        val snapshot = latestSnapshot(tablePath, engine)
        assert(snapshot.getSchema === schema)
        assertFileTypePreviewEnabled(snapshot.getProtocol)
      }
    }
  }

  test("create table without file columns doesn't enable the fileType features") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, new StructType().add("id", IntegerType.INTEGER))
      val protocol = protocolOfCommit(tablePath, 0)
      Seq("fileType", "fileType-preview").foreach { feature =>
        assert(!protocol.getReaderFeatures.contains(feature))
        assert(!protocol.getWriterFeatures.contains(feature))
      }
    }
  }

  test("create table with the stable fileType feature doesn't add fileType-preview") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(
        engine,
        tablePath,
        new StructType().add("f", file),
        tableProperties = Map("delta.feature.fileType" -> "supported"))
      val protocol = protocolOfCommit(tablePath, 0)
      assert(protocol.getReaderFeatures.contains("fileType"))
      assert(protocol.getWriterFeatures.contains("fileType"))
      assert(!protocol.getReaderFeatures.contains("fileType-preview"))
      assert(!protocol.getWriterFeatures.contains("fileType-preview"))
    }
  }

  test("adding a file column to an existing table needs column mapping, not supported yet") {
    withTempDirAndEngine { (tablePath, engine) =>
      val initialSchema = new StructType().add("id", IntegerType.INTEGER)
      createEmptyTable(engine, tablePath, initialSchema)
      assert(!protocolOfCommit(tablePath, 0).getReaderFeatures.contains("fileType-preview"))

      // Kernel only supports schema evolution on column mapping tables, which it can't combine
      // with file columns yet.
      val newSchema = initialSchema.add("f", file)
      val e = intercept[KernelException] {
        updateTableMetadata(engine, tablePath, newSchema)
      }
      assert(e.getMessage.toLowerCase.contains("column mapping"))
    }
  }

  test("a file column cannot be a partition column") {
    withTempDirAndEngine { (tablePath, engine) =>
      val e = intercept[KernelException] {
        createEmptyTable(
          engine,
          tablePath,
          new StructType().add("id", IntegerType.INTEGER).add("f", file),
          partCols = Seq("f"))
      }
      assert(e.getMessage.contains(
        "Kernel doesn't support writing data with partition column (f) of type: file"))
    }
  }

  test("a file column cannot be a clustering column") {
    withTempDirAndEngine { (tablePath, engine) =>
      val e = intercept[KernelException] {
        createEmptyTable(
          engine,
          tablePath,
          new StructType().add("id", IntegerType.INTEGER).add("f", file),
          clusteringColsOpt = Some(List(new Column("f"))))
      }
      assert(e.getMessage.contains("Clustering is not supported because the following column"))
      assert(e.getMessage.contains("column(`f`) : file"))
    }
  }

  Seq("name", "id").foreach { mode =>
    test(s"create table with file columns and column mapping mode $mode is not supported yet") {
      withTempDirAndEngine { (tablePath, engine) =>
        val e = intercept[KernelException] {
          createEmptyTable(
            engine,
            tablePath,
            new StructType().add("id", IntegerType.INTEGER).add("f", file),
            tableProperties = Map("delta.columnMapping.mode" -> mode))
        }
        assert(e.getMessage.contains("fileType-preview"))
        assert(!new File(tablePath, "_delta_log/00000000000000000000.json").exists())
      }
    }
  }

  Seq("delta.enableIcebergCompatV2", "delta.enableIcebergCompatV3").foreach { compatProp =>
    test(s"file columns are rejected with $compatProp") {
      withTempDirAndEngine { (tablePath, engine) =>
        val e = intercept[KernelException] {
          createEmptyTable(
            engine,
            tablePath,
            new StructType().add("id", IntegerType.INTEGER).add("f", file),
            tableProperties = Map(compatProp -> "true", "delta.columnMapping.mode" -> "name"))
        }
        assert(e.getMessage.contains("file"), e.getMessage)
      }
    }
  }

  test("statistics columns exclude file columns and they don't use an indexed column slot") {
    val schema = new StructType()
      .add("f", file)
      .add("id", IntegerType.INTEGER)
      .add("s", new StructType().add("inner", file).add("x", LongType.LONG))
      .add("y", StringType.STRING)
    val all = SchemaUtils.collectLeafColumns(schema, Set.empty[String].asJava, -1)
    assert(all.asScala.map(_.getNames.toSeq) === Seq(Seq("id"), Seq("s", "x"), Seq("y")))
    val firstTwo = SchemaUtils.collectLeafColumns(schema, Set.empty[String].asJava, 2)
    assert(firstTwo.asScala.map(_.getNames.toSeq) === Seq(Seq("id"), Seq("s", "x")))
  }

  /** Writes a commit file with the given actions (one JSON object per line). */
  private def writeCommit(tablePath: String, version: Long, actions: Seq[String]): Unit = {
    val logDir = new File(tablePath, "_delta_log")
    logDir.mkdirs()
    Files.write(
      new File(logDir, f"$version%020d.json").toPath,
      actions.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
  }

  private def metadataJson(schema: StructType): String = {
    val schemaString = schema.toJson.replace("\\", "\\\\").replace("\"", "\\\"")
    s"""{"metaData":{"id":"test-id","format":{"provider":"parquet","options":{}},""" +
      s""""schemaString":"$schemaString","partitionColumns":[],"configuration":{},""" +
      s""""createdTime":0}}"""
  }

  test("loading a table with file columns fails if neither fileType feature is supported") {
    withTempDirAndEngine { (tablePath, engine) =>
      writeCommit(
        tablePath,
        0,
        Seq(
          """{"protocol":{"minReaderVersion":3,"minWriterVersion":7,""" +
            """"readerFeatures":[],"writerFeatures":[]}}""",
          metadataJson(new StructType().add("f", file))))
      val e = intercept[KernelException] {
        latestSnapshot(tablePath, engine)
      }
      assert(e.getMessage.contains(
        "contains columns of the file type, but its protocol supports neither"))
    }
  }

  test("tables with file sub-field statistics written by other engines are readable") {
    // Other engines (for example the Rust Kernel) write per-sub-field statistics for `file`
    // columns. Kernel doesn't use them yet, but they must not break stats parsing or skipping on
    // other columns.
    withTempDirAndEngine { (tablePath, engine) =>
      val schema = new StructType().add("id", IntegerType.INTEGER).add("f", file)
      def addJson(name: String, minId: Int, maxId: Int): String = {
        val stats =
          s"""{\\"numRecords\\":1,\\"minValues\\":{\\"id\\":$minId,\\"f\\":{\\"uri\\":\\"a\\",""" +
            s"""\\"size\\":1}},\\"maxValues\\":{\\"id\\":$maxId,\\"f\\":{\\"uri\\":\\"b\\",""" +
            s"""\\"size\\":9}},\\"nullCount\\":{\\"id\\":0,\\"f\\":{\\"uri\\":0,\\"offset\\":1,""" +
            s"""\\"size\\":0,\\"content_type\\":1,\\"checksum\\":1,\\"inline\\":1}}}"""
        s"""{"add":{"path":"$name","partitionValues":{},"size":1,"modificationTime":0,""" +
          s""""dataChange":true,"stats":"$stats"}}"""
      }
      writeCommit(
        tablePath,
        0,
        Seq(
          """{"protocol":{"minReaderVersion":3,"minWriterVersion":7,""" +
            """"readerFeatures":["fileType"],"writerFeatures":["fileType"]}}""",
          metadataJson(schema),
          addJson("a.parquet", 1, 5),
          addJson("b.parquet", 10, 20)))

      val snapshot = latestSnapshot(tablePath, engine)
      assert(snapshot.getSchema === schema)
      val filter = new Predicate(">", new Column("id"), Literal.ofInt(7))
      val scan = snapshot.getScanBuilder().withFilter(filter).build()
      val paths = collectScanFileRows(scan).map { row =>
        row.getStruct(row.getSchema.indexOf("add")).getString(0)
      }
      assert(paths.map(p => new File(p).getName) === Seq("b.parquet"))
    }
  }
}

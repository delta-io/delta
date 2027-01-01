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

import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._
import scala.collection.immutable.Seq

import io.delta.kernel.Table
import io.delta.kernel.defaults.utils.{TestRow, WriteUtils}
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.expressions.Literal
import io.delta.kernel.internal.TableConfig
import io.delta.kernel.types._

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, DeltaUnsupportedTableFeatureException}

import org.scalatest.funsuite.AnyFunSuite

/** Tables with objects: structs that the metadata key `__OBJECTS` lists. */
class DeltaObjectTypeSuite extends AnyFunSuite with WriteUtils {

  private def objects(paths: String*): FieldMetadata =
    FieldMetadata.builder().putStringArray("__OBJECTS", paths.toArray).build()

  private val attributes =
    new StructType().add("a", IntegerType.INTEGER).add("b", IntegerType.INTEGER)
  private val swapped = new StructType().add("b", IntegerType.INTEGER).add("a", IntegerType.INTEGER)

  private def schema(
      o: DataType = attributes,
      metadata: FieldMetadata = objects("")): StructType =
    new StructType().add("id", IntegerType.INTEGER).add("o", o, true, metadata)

  private def append(
      engine: Engine,
      path: String,
      dataSchema: StructType,
      isNewTable: Boolean = false): Seq[TestRow] = {
    val data = generateData(dataSchema, Seq.empty, Map.empty, batchSize = 5, numBatches = 1)
    appendData(
      engine,
      path,
      isNewTable,
      if (isNewTable) dataSchema else null,
      data = Seq(Map.empty[String, Literal] -> data))
    data.flatMap(_.toTestRows)
  }

  private def supportsObjects(engine: Engine, path: String): Boolean =
    getProtocol(engine, path).getWriterFeatures.contains("objectType-dev")

  private def currentSchema(engine: Engine, path: String): StructType =
    Table.forPath(engine, path).getLatestSnapshot(engine).getSchema

  test("create, write, read") {
    withTempDirAndEngine { (path, engine) =>
      val rows = append(engine, path, schema(), isNewTable = true)
      assert(supportsObjects(engine, path))
      assert(getProtocol(engine, path).getReaderFeatures.isEmpty)
      assert(currentSchema(engine, path) === schema())
      val more = append(engine, path, schema())
      checkTable(path, rows ++ more)
      Table.forPath(engine, path).checkpoint(engine, 1)
      assert(currentSchema(engine, path) === schema())
      // The marker stays when a transaction changes other metadata.
      updateTableMetadata(engine, path, tableProperties = Map("delta.appendOnly" -> "true"))
      assert(currentSchema(engine, path) === schema())
      assert(append(engine, path, schema()).nonEmpty)
    }
  }

  // The Delta version that Kernel's tests use doesn't know the feature.
  test("another client without the feature reads structs and can't write") {
    withTempDirAndEngine { (path, engine) =>
      val rows = append(engine, path, schema(), isNewTable = true)
      val df = spark.read.format("delta").load(path)
      assert(df.schema("o").dataType.simpleString === "struct<a:int,b:int>")
      assert(df.count() === rows.size)
      assert(df.select("o.b").collect().map(r => r.get(0)).toSet ===
        readTableUsingKernel(engine, path, currentSchema(engine, path))
          .flatMap(_.toTestRows).map(_.toSeq(1).asInstanceOf[TestRow].toSeq(1)).toSet)
      val e = intercept[DeltaUnsupportedTableFeatureException](
        df.write.format("delta").mode("append").save(path))
      assert(e.getMessage.contains("objectType-dev"), e.getMessage)
      checkTable(path, rows)
    }
  }

  test("a write with other names, another order or a struct fails") {
    withTempDirAndEngine { (path, engine) =>
      val rows = append(engine, path, schema(), isNewTable = true)
      Seq(
        schema(o = swapped),
        schema(o = new StructType().add("a", IntegerType.INTEGER).add("c", IntegerType.INTEGER)),
        schema(o = new StructType().add("a", IntegerType.INTEGER)),
        schema(metadata = FieldMetadata.empty())).foreach { s =>
        intercept[KernelException](append(engine, path, s))
      }
      checkTable(path, rows)
    }
  }

  test("a table without objects doesn't get the feature") {
    withTempDirAndEngine { (path, engine) =>
      append(engine, path, schema(metadata = FieldMetadata.empty()), isNewTable = true)
      assert(!supportsObjects(engine, path))
    }
  }

  test("an invalid marker fails") {
    withTempDirAndEngine { (path, engine) =>
      intercept[KernelException](
        createEmptyTable(engine, path, schema(metadata = objects("element"))))
    }
    withTempDirAndEngine { (path, engine) =>
      append(engine, path, schema(), isNewTable = true)
      // Write the log entry directly, as no client writes such a marker.
      val log = Paths.get(path, "_delta_log")
      val marker = """__OBJECTS\":[\"\"]"""
      val metadata = Files.readAllLines(log.resolve("00000000000000000000.json")).asScala
        .find(_.startsWith("{\"metaData\"")).get
      assert(metadata.contains(marker), metadata)
      Files.write(
        log.resolve("00000000000000000001.json"),
        metadata.replace(marker, """__OBJECTS\":[\"key\"]""").getBytes("UTF-8"))
      val e = intercept[KernelException](currentSchema(engine, path))
      assert(e.getMessage.contains("does not lead to a struct"), e.getMessage)
    }
  }

  // An engine with an object type can have written the key with an older Delta client.
  Seq("\"\"", "\"key\"").foreach { marker =>
    test(s"markers in a table without the feature are ignored: $marker") {
      withTempDirAndEngine { (path, engine) =>
        val plain = schema(metadata = FieldMetadata.empty())
        val rows = append(engine, path, plain, isNewTable = true)
        val log = DeltaLog.forTable(spark, path)
        val txn = log.startTransaction()
        val marked = org.apache.spark.sql.types.StructType(txn.metadata.schema.map { f =>
          if (f.name == "o") {
            f.copy(metadata =
              org.apache.spark.sql.types.Metadata.fromJson(s"{\"__OBJECTS\":[$marker]}"))
          } else f
        })
        txn.commit(
          Seq(txn.metadata.copy(schemaString = marked.json)),
          DeltaOperations.ManualUpdate)
        assert(log.update().metadata.schemaString.contains("__OBJECTS"))

        assert(currentSchema(engine, path) === plain)
        val more = append(engine, path, plain)
        checkTable(path, rows ++ more)
        assert(!supportsObjects(engine, path))
        // A change of other metadata neither adds the feature nor writes the marker again.
        updateTableMetadata(engine, path, tableProperties = Map("delta.appendOnly" -> "true"))
        assert(!supportsObjects(engine, path))
        assert(!getMetadata(engine, path).getSchemaString.contains("__OBJECTS"))
      }
    }
  }

  test("schema evolution: new object, renamed attribute, object to struct") {
    withTempDirAndEngine { (path, engine) =>
      createEmptyTable(
        engine,
        path,
        schema(metadata = FieldMetadata.empty()),
        tableProperties = Map(TableConfig.COLUMN_MAPPING_MODE.getKey -> "name"))
      assert(!supportsObjects(engine, path))
      // The existing column and a new one become objects.
      def mark(field: StructField, paths: String*): StructField = {
        val builder = FieldMetadata.builder().fromMetadata(field.getMetadata).remove("__OBJECTS")
        if (paths.nonEmpty) builder.putStringArray("__OBJECTS", paths.toArray)
        field.withNewMetadata(builder.build())
      }
      val before = currentSchema(engine, path)
      val added = new StructField("l", new ArrayType(attributes, true), true)
      updateTableMetadata(
        engine,
        path,
        new StructType().add(before.get("id")).add(mark(before.get("o"), ""))
          .add(mark(added, "element")))
      assert(supportsObjects(engine, path))
      val evolved = currentSchema(engine, path)
      assert(evolved.get("o").getObjectPaths.asScala === Seq(""))
      assert(evolved.get("l").getObjectPaths.asScala === Seq("element"))

      // Rename an attribute
      val o = evolved.get("o")
      val a = o.getDataType.asInstanceOf[StructType].get("a")
      val b = o.getDataType.asInstanceOf[StructType].get("b")
      val renamed = new StructType()
        .add(new StructField("z", a.getDataType, a.isNullable, a.getMetadata)).add(b)
      updateTableMetadata(
        engine,
        path,
        new StructType().add(evolved.get("id")).add(o.withDataType(renamed)).add(evolved.get("l")))
      val afterRename = currentSchema(engine, path)
      assert(afterRename.get("o").getObjectPaths.asScala === Seq(""))
      assert(
        afterRename.get("o").getDataType.asInstanceOf[StructType].fieldNames.asScala ===
          Seq("z", "b"))

      // Objects become structs, the feature stays.
      updateTableMetadata(
        engine,
        path,
        new StructType().add(afterRename.get("id")).add(mark(afterRename.get("o")))
          .add(afterRename.get("l")))
      assert(currentSchema(engine, path).get("o").getObjectPaths.isEmpty)
      assert(currentSchema(engine, path).get("l").getObjectPaths.asScala === Seq("element"))
      assert(supportsObjects(engine, path))
    }
  }
}

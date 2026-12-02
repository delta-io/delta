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
package io.delta.kernel.types

import scala.collection.JavaConverters._

import org.scalatest.funsuite.AnyFunSuite

class FileTypeSuite extends AnyFunSuite {

  test("physical type has the six optional sub-fields in canonical order") {
    val physical = FileType.FILE.getPhysicalType
    val expected = new StructType()
      .add("uri", StringType.STRING, true)
      .add("offset", LongType.LONG, true)
      .add("size", LongType.LONG, true)
      .add("content_type", StringType.STRING, true)
      .add("checksum", StringType.STRING, true)
      .add("inline", BinaryType.BINARY, true)
    assert(physical === expected)
    assert(physical.fieldNames().asScala === FileType.getSubFieldNames.asScala)
    assert(FileType.NUM_RESERVED_FIELD_IDS === 6)
  }

  test("reserved field id offsets match the Iceberg FILE type") {
    Seq(
      "uri" -> 1,
      "offset" -> 2,
      "size" -> 3,
      "content_type" -> 4,
      "checksum" -> 5,
      "inline" -> 6).foreach { case (name, offset) =>
      assert(FileType.getReservedFieldIdOffset(name) === offset)
    }
    Seq("URI", "path", "").foreach { name =>
      val e = intercept[IllegalArgumentException](FileType.getReservedFieldIdOffset(name))
      assert(e.getMessage.contains("is not a sub-field of the file type"))
    }
  }

  test("file is a distinct, non-primitive, non-nested type") {
    assert(!FileType.FILE.isNested)
    assert(FileType.FILE.toString === "file")
    assert(!BasePrimitiveType.isPrimitiveType("file"))
    assert(!BasePrimitiveType.getAllPrimitiveTypes.asScala.exists(_.isInstanceOf[FileType]))
    // A `file` is not interchangeable with a struct that has the same sub-fields.
    assert(FileType.FILE !== FileType.FILE.getPhysicalType)
    assert(FileType.FILE.getPhysicalType !== FileType.FILE)
    assert(!FileType.FILE.equivalent(FileType.FILE.getPhysicalType))
    assert(!FileType.FILE.isWriteCompatible(FileType.FILE.getPhysicalType))
    assert(FileType.FILE.equivalent(FileType.FILE))
    assert(FileType.FILE.isWriteCompatible(FileType.FILE))
    assert(FileType.FILE.hashCode === FileType.FILE.hashCode)
  }

  test("containsFileType") {
    val structWithFile = new StructType().add("f", FileType.FILE)
    Seq(
      FileType.FILE -> true,
      structWithFile -> true,
      new StructType().add("s", structWithFile) -> true,
      new ArrayType(FileType.FILE, true) -> true,
      new MapType(StringType.STRING, FileType.FILE, true) -> true,
      new MapType(StringType.STRING, new ArrayType(structWithFile, true), true) -> true,
      StringType.STRING -> false,
      FileType.FILE.getPhysicalType -> false,
      new ArrayType(BinaryType.BINARY, true) -> false,
      new MapType(StringType.STRING, LongType.LONG, true) -> false).foreach {
      case (dataType, expected) =>
        assert(FileType.containsFileType(dataType) === expected, s"for $dataType")
    }
  }

  test("file is allowed as a map value and an array element") {
    new MapType(StringType.STRING, FileType.FILE, true)
    new MapType(
      new StructField("key", StringType.STRING, false),
      new StructField("value", FileType.FILE, true))
    new ArrayType(FileType.FILE, true)
  }

  test("file is rejected in a map key at any depth") {
    val structWithFile = new StructType().add("f", FileType.FILE)
    Seq(
      FileType.FILE,
      structWithFile,
      new ArrayType(FileType.FILE, true),
      new ArrayType(structWithFile, true),
      new MapType(StringType.STRING, FileType.FILE, true)).foreach { keyType =>
      Seq(
        () => new MapType(keyType, StringType.STRING, true),
        () =>
          new MapType(
            new StructField("key", keyType, false),
            new StructField("value", StringType.STRING, true))).foreach { create =>
        val e = intercept[IllegalArgumentException](create())
        assert(
          e.getMessage.contains("MapType does not support keys that contain the file type"),
          s"for key type $keyType")
      }
    }
  }
}

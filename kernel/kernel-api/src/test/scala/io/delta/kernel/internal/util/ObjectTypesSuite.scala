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

package io.delta.kernel.internal.util

import scala.collection.JavaConverters._

import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.internal.types.DataTypeJsonSerDe
import io.delta.kernel.types._

import org.scalatest.funsuite.AnyFunSuite

class ObjectTypesSuite extends AnyFunSuite {
  private val struct = new StructType().add("a", IntegerType.INTEGER).add("b", StringType.STRING)

  private def objects(paths: String*): FieldMetadata =
    FieldMetadata.builder().putStringArray(StructField.OBJECTS_METADATA_KEY, paths.toArray).build()

  private def schema(dataType: DataType, metadata: FieldMetadata): StructType =
    new StructType().add("id", IntegerType.INTEGER).add("o", dataType, true, metadata)

  private val arr = new ArrayType(struct, true)
  private val map = new MapType(struct, arr, true)

  Seq(
    (struct, Seq("")),
    (arr, Seq("element")),
    (map, Seq("key", "value.element")),
    (map, Seq("value.element", "key")),
    (new ArrayType(map, true), Seq("element.value.element"))).foreach { case (dataType, paths) =>
    test(s"valid: $dataType, $paths") {
      val original = schema(dataType, objects(paths: _*))
      assert(ObjectTypes.hasObjects(original))
      ObjectTypes.validate(original)
      val parsed = DataTypeJsonSerDe.deserializeStructType(original.toJson)
      assert(parsed === original)
      assert(parsed.get("o").getObjectPaths.asScala === paths)
      // Inside another struct
      ObjectTypes.validate(new StructType().add("outer", new ArrayType(original, true)))
    }
  }

  Seq(
    (struct, Seq("a"), "does not lead to a struct"),
    (struct, Seq("element"), "does not lead to a struct"),
    (struct, Seq("", ""), "twice"),
    (arr, Seq(""), "does not lead to a struct"),
    (arr, Seq("element", "element.a"), "does not lead to a struct"),
    (arr, Seq("element."), "does not lead to a struct"),
    (map, Seq("value"), "does not lead to a struct"),
    (new ArrayType(StringType.STRING, true), Seq("element"), "does not lead to a struct"),
    (new StructType().add("", IntegerType.INTEGER), Seq(""), "has an empty name")).foreach {
    case (dataType, paths, message) =>
      test(s"invalid: $dataType, $paths") {
        // Also from inside another struct, as all levels are checked.
        val invalid = schema(dataType, objects(paths: _*))
        Seq(invalid, new StructType().add("outer", new ArrayType(invalid, true))).foreach { s =>
          val e = intercept[KernelException](ObjectTypes.validate(s))
          assert(e.getMessage.contains(message), e.getMessage)
        }
      }
  }

  Seq("[]", "[1]", "\"\"", "true", "{}", "null").foreach { json =>
    test(s"invalid: not an array of strings, $json") {
      val s = schema(struct, objects("")).toJson.replace("[\"\"]", json)
      assert(s.contains(s"\"__OBJECTS\":$json"), s)
      intercept[KernelException](ObjectTypes.validate(DataTypeJsonSerDe.deserializeStructType(s)))
    }
  }
}

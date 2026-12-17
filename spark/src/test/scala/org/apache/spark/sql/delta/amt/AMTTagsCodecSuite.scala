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

import java.nio.charset.StandardCharsets

import org.apache.spark.sql.delta.util.JsonUtils
import com.fasterxml.jackson.databind.node.ObjectNode

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.types.variant.VariantBuilder
import org.apache.spark.unsafe.types.VariantVal

class AMTTagsCodecSuite extends SparkFunSuite {
  private def variant(json: String): VariantVal = {
    val value = VariantBuilder.parseJson(json, false)
    new VariantVal(value.getValue, value.getMetadata)
  }

  test("encoding preserves exact strings, native nulls and literal keys") {
    val unicodeKey = new String(Array(0x96ea, 0xd83d, 0xde80).map(_.toChar))
    val tags = Map(
      "nil" -> null,
      "text" -> "null",
      "" -> "",
      "a.b" -> "0042",
      "$['owner']" -> "literal path",
      "quo'te\\\"\n\u0001" -> "+42",
      unicodeKey -> "-0",
      "max" -> Long.MaxValue.toString,
      "min" -> Long.MinValue.toString,
      "overflow" -> "9223372036854775808",
      "space" -> " 42 ",
      "negative" -> "-42",
      "zero" -> "0",
      "leading" -> "01",
      "belowMin" -> "-9223372036854775809")
    val encoded = AMTTagsCodec.encode(tags)
    val expected = JsonUtils.mapper.readTree("""{
      "nil":null,"text":"null","":"","a.b":"0042","$['owner']":"literal path",
      "max":9223372036854775807,"min":-9223372036854775808,
      "overflow":"9223372036854775808","space":" 42 ","negative":-42,
      "zero":0,"leading":"01","belowMin":"-9223372036854775809"
    }""")
    val actual = JsonUtils.mapper.readTree(encoded.toString)
    expected.asInstanceOf[ObjectNode]
      .put("quo'te\\\"\n\u0001", "+42")
      .put(unicodeKey, "-0")
    assert(actual == expected)
    assert(AMTTagsCodec.decode(encoded) == tags)
  }

  test("encoding rejects unpaired surrogates in tag keys and values") {
    Seq(0xd800, 0xdc00).foreach { codeUnit =>
      withClue(s"code unit $codeUnit: ") {
        val invalid = codeUnit.toChar.toString
        intercept[SparkException](AMTTagsCodec.encode(Map(invalid -> "value")))
        intercept[SparkException](AMTTagsCodec.encode(Map("key" -> invalid)))
      }
    }
  }

  test("decoding accepts independently constructed Variant objects") {
    val unicodeKey = 0x96ea.toChar.toString
    val fixture = variant("""{
      "owner":"team","a.b":"0042","nil":null,"n":-42,
      "short":128,"int":32768,"long":2147483648,
      "$['owner']":"literal","$.a":"dot","$['a']['b']":"steps","unicode-key":"unicode"
    }""".replace("unicode-key", unicodeKey))
    assert(AMTTagsCodec.decode(fixture) ==
      Map("owner" -> "team", "a.b" -> "0042", "nil" -> null, "n" -> "-42",
        "short" -> "128", "int" -> "32768", "long" -> "2147483648",
        "$['owner']" -> "literal", "$.a" -> "dot", "$['a']['b']" -> "steps",
        unicodeKey -> "unicode"))
  }

  test("empty tag maps round trip and null codec inputs are rejected") {
    val empty = AMTTagsCodec.encode(Map.empty)
    assert(empty.toString == "{}")
    assert(AMTTagsCodec.decode(empty) == Map.empty)
    intercept[SparkException](AMTTagsCodec.encode(null))
    intercept[SparkException](AMTTagsCodec.decode(null))
  }

  test("tags codec rejects malformed shapes, scalar types and duplicate literal keys") {
    val invalidTags = Seq(
      "null" -> "top-level null is not an object",
      "[]" -> "top-level array is not an object",
      "1" -> "top-level number is not an object",
      """{"sensitive":true}""" -> "boolean is not an allowed tag scalar",
      """{"a":{}}""" -> "object is not an allowed tag scalar",
      """{"a":1.5}""" -> "numeric tag must be a Long")
    val duplicate = variant("""{"a":1,"b":1}""")
    val metadata = duplicate.getMetadata.clone()
    val secondKey = "b".getBytes(StandardCharsets.UTF_8)
    val offset = metadata.sliding(secondKey.length).indexWhere(_.sameElements(secondKey))
    assert(offset >= 0)
    metadata(offset) = 'a'.toByte
    val duplicateKeys = new VariantVal(duplicate.getValue, metadata)
    (invalidTags.map { case (json, reason) => variant(json) -> reason } :+
      (duplicateKeys -> "duplicate decoded key")).foreach { case (bound, reason) =>
      withClue(s"$reason: ") {
        val error = intercept[SparkException](AMTTagsCodec.decode(bound))
        assert(error.getCondition == "INTERNAL_ERROR")
        assert(!error.getMessage.contains("sensitive"))
        assert(error.getCause == null)
      }
    }
  }

}

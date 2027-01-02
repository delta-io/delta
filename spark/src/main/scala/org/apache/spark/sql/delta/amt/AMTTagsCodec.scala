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
import java.util.ArrayList

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.types.variant.{Variant, VariantBuilder}
import org.apache.spark.types.variant.VariantUtil.Type
import org.apache.spark.unsafe.types.VariantVal

/** Converts tag maps to Variant objects with literal field names. */
private[amt] object AMTTagsCodec {
  private def corrupt(): Nothing =
    throw SparkException.internalError("Malformed AMT tags Variant bounds")

  def encode(tags: Map[String, String]): VariantVal = {
    if (tags == null) corrupt()
    val builder = new VariantBuilder(false)
    val start = builder.getWritePos
    val fields = new ArrayList[VariantBuilder.FieldEntry](tags.size)
    val utf8 = StandardCharsets.UTF_8.newEncoder()
    tags.foreach { case (tagKey, value) =>
      // Direct VariantBuilder string writes replace unpaired surrogates.
      if (!utf8.canEncode(tagKey) || (value != null && !utf8.canEncode(value))) corrupt()
      val id = builder.addKey(tagKey)
      fields.add(new VariantBuilder.FieldEntry(tagKey, id, builder.getWritePos - start))
      // Use a Long only when decimal formatting reproduces the original tag string.
      // For example, "0042" stays a string because formatting Long 42 produces "42".
      if (value == null) builder.appendNull()
      else Try(value.toLong).toOption.filter(_.toString == value) match {
        case Some(number) => builder.appendLong(number)
        case None => builder.appendString(value)
      }
    }
    builder.finishWritingObject(start, fields)
    val variant = builder.result()
    new VariantVal(variant.getValue, variant.getMetadata)
  }

  def decode(value: VariantVal): Map[String, String] = {
    try {
      if (value == null) corrupt()
      val boundObject = new Variant(value.getValue, value.getMetadata)
      if (boundObject.getType != Type.OBJECT) corrupt()
      val fields = (0 until boundObject.objectSize()).map { index =>
        val field = boundObject.getFieldAtIndex(index)
        val tagValue = field.value.getType match {
          case Type.NULL => null
          case Type.STRING => field.value.getString
          // Variant reports all 1-, 2-, 4- and 8-byte integers as LONG.
          case Type.LONG => field.value.getLong.toString
          case _ => corrupt()
        }
        field.key -> tagValue
      }
      val tags = fields.toMap
      if (tags.size != fields.size) corrupt()
      tags
    } catch {
      // Parser errors can include tag contents, so expose only the fixed corruption message.
      case NonFatal(_) => corrupt()
    }
  }
}

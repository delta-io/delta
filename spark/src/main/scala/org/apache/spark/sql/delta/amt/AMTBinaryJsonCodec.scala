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

import java.nio.{ByteBuffer, ByteOrder}
import java.util.Arrays

import scala.util.control.NonFatal

import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.sources.DeltaSQLConf.AMTBinaryJsonCompressionPolicy
import org.apache.spark.sql.delta.util.Codec.Base85Codec
import com.fasterxml.jackson.core.{JsonGenerator, JsonParser, JsonToken}
import com.fasterxml.jackson.databind.{DeserializationContext, JsonDeserializer, JsonMappingException, JsonSerializer, SerializerProvider}
import com.github.luben.zstd.Zstd

import org.apache.spark.sql.SparkSession

/**
 * Encodes AMT bitmap and key-metadata bytes as versioned JSON strings and decodes them.
 *
 * JSON string: [decimal format version]:[encoded envelope]
 *  - The text prefix selects the encoding, envelope layout and compression format.
 *  - The colon separates the version from the envelope and cannot occur in legacy Base64.
 *  - Readers strip the prefix before decoding the envelope. Missing or unsupported prefixes
 *    return [[MalformedInput]].
 *
 * See [[ConstantsForFormatVersion1]] for the version 1 envelope.
 */
object AMTBinaryJsonCodec {

  val MAX_SUPPORTED_FORMAT_VERSION = 1

  case class EncodeOptions(formatVersion: Int, compressionPolicy: String) {
    require(formatVersion >= 1 && formatVersion <= MAX_SUPPORTED_FORMAT_VERSION,
      s"Unsupported AMT binary JSON format version: $formatVersion")
  }

  def encodeOptions(spark: SparkSession): EncodeOptions = {
    EncodeOptions(
      formatVersion = spark.conf.get(DeltaSQLConf.AMT_BINARY_JSON_FORMAT_VERSION),
      compressionPolicy = spark.conf.get(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY))
  }

  /** A payload exceeds its signed length header's capacity under the configured policy. */
  case class PayloadTooLarge(storedLength: Int, maxStoredLength: Int)

  sealed trait DecodeError

  /** Envelope validation or an underlying decoder rejected the input. */
  case class MalformedInput(reason: String) extends DecodeError

  /**
   * Encodes original bytes using the write-option's format version and compression policy.
   *
   * @return the versioned string, or a [[PayloadTooLarge]] signaling an encoding failure due to
   *         payload size limits according to the session's configured format.
   */
  def encode(
      options: EncodeOptions,
      originalBytes: Array[Byte]): Either[PayloadTooLarge, String] = {
    val EncodeOptions(formatVersion, compressionPolicy) = options
    require(AMTBinaryJsonCompressionPolicy.VALUES.contains(compressionPolicy),
      s"Unsupported AMT binary JSON compression policy: $compressionPolicy")
    val prefix = versionPrefix(formatVersion)
    val encodedEnvelope = formatVersion match {
      case 1 => encodeFormatVersion1(originalBytes, compressionPolicy)
      case version =>
        throw new IllegalArgumentException(s"Unsupported AMT binary JSON format version: $version")
    }
    encodedEnvelope.map(prefix + _)
  }

  private[amt] def encode(
      spark: SparkSession,
      originalBytes: Array[Byte]): Either[PayloadTooLarge, String] = {
    encode(encodeOptions(spark), originalBytes)
  }

  private def versionPrefix(formatVersion: Int): String = s"$formatVersion:"

  /**
   * Format version 1: "1:" + Z85([signed length][stored payload][zero padding]).
   *
   * Envelope before Z85 encoding:
   *  - Signed length: a two-byte big-endian integer. Its magnitude counts only the stored
   *    payload bytes, excluding the header and padding.
   *  - Stored payload: a non-negative length denotes raw bytes. A negative length denotes
   *    a single ZSTD frame with Frame Content Size present. The writer uses level 1.
   *  - Zero padding: Z85 requires four-byte blocks, so the writer appends 0 to 3 zero bytes
   *    to the header and payload. The length lets readers preserve trailing payload zeros.
   *
   * Raw and compressed payloads can contain at most 32767 stored bytes. A length of -32768
   * is invalid. The text prefix is outside the envelope and does not affect padding.
   */
  private[delta] object ConstantsForFormatVersion1 {
    val VERSION_PREFIX = versionPrefix(1)
    val PAYLOAD_LENGTH_HEADER_SIZE = java.lang.Short.BYTES // 2 bytes
    val MAX_PAYLOAD_BYTES = Short.MaxValue.toInt
    val MAX_ENCODED_LENGTH = encodedLength(MAX_PAYLOAD_BYTES, PAYLOAD_LENGTH_HEADER_SIZE)
  }

  /**
   * Encodes the V1 envelope as Z85 without the version prefix.
   * See details in [[ConstantsForFormatVersion1]].
   */
  private def encodeFormatVersion1(
      originalBytes: Array[Byte],
      compressionPolicy: String): Either[PayloadTooLarge, String] = {
    import ConstantsForFormatVersion1._

    /** Frames the selected payload to store with the V1 header envelope and encodes it as Z85. */
    def encodePayload(
        payload: Array[Byte],
        isCompressed: Boolean): Either[PayloadTooLarge, String] = {
      if (payload.length > MAX_PAYLOAD_BYTES) {
        return Left(PayloadTooLarge(payload.length, MAX_PAYLOAD_BYTES))
      }
      val envelope = ByteBuffer
        .allocate(PAYLOAD_LENGTH_HEADER_SIZE + payload.length)
        .order(ByteOrder.BIG_ENDIAN)
      val signedLengthHeader = if (isCompressed) -payload.length else payload.length
      envelope.putShort(signedLengthHeader.toShort)
      envelope.put(payload)
      Right(Base85Codec.encodeBytes(envelope.array()))
    }

    if (originalBytes.isEmpty) {
      return encodePayload(originalBytes, isCompressed = false)
    }

    compressionPolicy match {
      case AMTBinaryJsonCompressionPolicy.DISABLED =>
        encodePayload(originalBytes, isCompressed = false)
      case AMTBinaryJsonCompressionPolicy.IF_BENEFICIAL =>
        val compressedBytes = ZstdCompression.compress(originalBytes)
        // Compression is beneficial if the calculated encoded length of the compressed payload is
        // less than that of the original payload. If not, we store the raw payload instead to avoid
        // the overhead of decompressing during decoding.
        val isCompressionBeneficial =
          encodedLength(compressedBytes.length, PAYLOAD_LENGTH_HEADER_SIZE) <
            encodedLength(originalBytes.length, PAYLOAD_LENGTH_HEADER_SIZE)
        if (isCompressionBeneficial) {
          encodePayload(compressedBytes, isCompressed = true)
        } else {
          encodePayload(originalBytes, isCompressed = false)
        }
    }
  }

  /** Calculates the Z85-encoded length of the full envelope (payload + header). */
  private[amt] def encodedLength(storedLength: Int, headerSize: Int): Long =
    // Each 4-byte envelope block will be encoded into a 5-character Z85 block. If the envelope is
    // not a multiple of 4, we will pad the last block with zero bytes until it is.
    5L * ((headerSize.toLong + storedLength + (4 - 1)) / 4)

  /** Calculates the Z85-decoded length of the encoded string. */
  private[amt] def decodedLength(encodedLength: Long): Long = {
    require(encodedLength % 5 == 0, "Encoded length must be a multiple of 5")
    (encodedLength / 5) * 4
  }

  /**
   * Selects the decoder from the version prefix and passes it the encoded envelope.
   *
   * @return the original bytes, or a [[DecodeError]] signaling any decoding failure.
   */
  def decode(encoded: String): Either[DecodeError, Array[Byte]] = {
    if (encoded == null || encoded.isEmpty) {
      return Left(MalformedInput("Invalid encoded string length"))
    }

    val version1Prefix = ConstantsForFormatVersion1.VERSION_PREFIX
    if (encoded.startsWith(version1Prefix)) {
      decodeFormatVersion1(encoded.substring(version1Prefix.length))
    } else {
      Left(MalformedInput("Missing or unsupported format version prefix"))
    }
  }

  /**
   * Decodes a Z85 envelope without the version prefix.
   * See details in [[ConstantsForFormatVersion1]].
   */
  private def decodeFormatVersion1(
      encoded: String): Either[DecodeError, Array[Byte]] = {
    import ConstantsForFormatVersion1._

    if (encoded.isEmpty || encoded.length > MAX_ENCODED_LENGTH) {
      return Left(MalformedInput("Invalid encoded string length"))
    }

    val decodedEnvelope = try {
      Base85Codec.decodeAlignedBytes(encoded)
    } catch {
      case NonFatal(_) => return Left(MalformedInput("Z85 decoding failure"))
    }
    val buffer = ByteBuffer.wrap(decodedEnvelope).order(ByteOrder.BIG_ENDIAN)
    val signedLengthHeader = buffer.getShort.toInt
    val isCompressed = signedLengthHeader < 0
    val payloadLengthFromHeader = math.abs(signedLengthHeader)
    if (payloadLengthFromHeader > MAX_PAYLOAD_BYTES) {
      return Left(MalformedInput("Invalid stored payload length"))
    }
    val expectedDecodedEnvelopeLength =
      decodedLength(encodedLength(payloadLengthFromHeader, PAYLOAD_LENGTH_HEADER_SIZE))
    // [decoded envelope] = [header] + [payload] + [0~3 padded zeros]
    assert(expectedDecodedEnvelopeLength >= PAYLOAD_LENGTH_HEADER_SIZE + payloadLengthFromHeader)
    if (decodedEnvelope.length != expectedDecodedEnvelopeLength) {
      return Left(MalformedInput("Invalid decoded envelope length"))
    }

    val storedPayloadBytes = Arrays.copyOfRange(
      /* original = */ decodedEnvelope,
      /* from = */ PAYLOAD_LENGTH_HEADER_SIZE,
      /* to = */ PAYLOAD_LENGTH_HEADER_SIZE + payloadLengthFromHeader)
    if (!isCompressed) {
      return Right(storedPayloadBytes)
    }

    try {
      Right(ZstdCompression.decompress(storedPayloadBytes))
    } catch {
      case NonFatal(_) => Left(MalformedInput("ZSTD decompression failure"))
    }
  }

  private object ZstdCompression {
    private val COMPRESSION_LEVEL = 1

    /** Writes a single ZSTD frame containing the original byte count. */
    def compress(originalBytes: Array[Byte]): Array[Byte] = {
      Zstd.compress(originalBytes, COMPRESSION_LEVEL)
    }

    /** Decompresses in one pass using the required Frame Content Size. */
    def decompress(compressedBytes: Array[Byte]): Array[Byte] = {
      val contentSize = Zstd.getFrameContentSize(compressedBytes)
      require(
        contentSize >= 0 && contentSize <= Int.MaxValue,
        "ZSTD Frame Content Size must be present and fit in a byte array"
      )
      val originalBytes = Zstd.decompress(compressedBytes, contentSize.toInt)
      require(
        originalBytes.length == contentSize,
        "ZSTD output length differs from Frame Content Size"
      )
      originalBytes
    }
  }

  /** Reports a binary value that exceeds the envelope's stored-payload limit to Jackson callers. */
  class PayloadTooLargeException(gen: JsonGenerator, error: PayloadTooLarge)
    extends JsonMappingException(gen,
      s"AMT binary payload has ${error.storedLength} stored bytes, exceeding " +
        s"the maximum of ${error.maxStoredLength}")

  /** Reports an invalid binary JSON value to Jackson callers. */
  class MalformedInputException(p: JsonParser, reason: String)
    extends JsonMappingException(p, s"Invalid AMT binary JSON value: $reason")

  /** Restricts binary fallback to the optional leaves, preserving failures in other fields. */
  def isAMTLeavesError(error: JsonMappingException): Boolean = {
    val path = error.getPath
    path.size() >= 2 &&
      path.get(0).getFieldName == "amtCheckpoint" &&
      path.get(1).getFieldName == "leaves"
  }

  /** Uses the caller's settings for all binary fields in this checkpoint write. */
  class Serializer extends JsonSerializer[Array[Byte]] {
    override def serialize(
        originalBytes: Array[Byte],
        gen: JsonGenerator,
        provider: SerializerProvider): Unit = {
      val options = provider.getAttribute(classOf[EncodeOptions]).asInstanceOf[EncodeOptions]
      require(options != null, "AMT binary JSON serialization requires EncodeOptions")
      encode(options, originalBytes) match {
        case Right(encodedStr) => gen.writeString(encodedStr)
        case Left(error) => throw new PayloadTooLargeException(gen, error)
      }
    }
  }

  /** Jackson deserializer for a binary field using this codec's envelope. */
  class Deserializer extends JsonDeserializer[Array[Byte]] {
    /** Decodes one binary field using its version prefix, independently of writer settings. */
    override def deserialize(p: JsonParser, ctxt: DeserializationContext): Array[Byte] = {
      if (!p.hasToken(JsonToken.VALUE_STRING)) {
        throw new MalformedInputException(p, "Expected a Z85 string")
      }
      decode(p.getText) match {
        case Right(originalBytes) => originalBytes
        case Left(MalformedInput(reason)) => throw new MalformedInputException(p, reason)
      }
    }
  }
}

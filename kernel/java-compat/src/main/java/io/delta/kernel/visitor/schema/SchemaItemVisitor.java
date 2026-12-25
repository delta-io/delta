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

package io.delta.kernel.visitor.schema;

import io.delta.kernel.types.FieldMetadata;

/**
 * Callback interface for building a kernel schema element-by-element.
 * Implementations call the appropriate method for each field, bottom-up: leaf fields
 * must be visited before the structs that contain them.
 *
 * <p>Each method returns an opaque ID that identifies the newly created field.
 * IDs are consumed when referenced by a parent struct ({@link #visitStruct}).
 * The ID returned by the final {@link #visitStruct} call is the root schema ID
 * that should be returned from {@link SchemaVisitor#visit}.
 */
public interface SchemaItemVisitor {
    long visitString(String name, boolean nullable, FieldMetadata metadata);
    long visitLong(String name, boolean nullable, FieldMetadata metadata);
    long visitInteger(String name, boolean nullable, FieldMetadata metadata);
    long visitShort(String name, boolean nullable, FieldMetadata metadata);
    long visitByte(String name, boolean nullable, FieldMetadata metadata);
    long visitFloat(String name, boolean nullable, FieldMetadata metadata);
    long visitDouble(String name, boolean nullable, FieldMetadata metadata);
    long visitBoolean(String name, boolean nullable, FieldMetadata metadata);
    long visitBinary(String name, boolean nullable, FieldMetadata metadata);
    long visitDate(String name, boolean nullable, FieldMetadata metadata);
    long visitTimestamp(String name, boolean nullable, FieldMetadata metadata);
    long visitTimestampNtz(String name, boolean nullable, FieldMetadata metadata);
    long visitIntervalYearMonth(String name, boolean nullable, FieldMetadata metadata);
    long visitIntervalDayTime(String name, boolean nullable, FieldMetadata metadata);
    long visitVoid(String name, boolean nullable, FieldMetadata metadata);

    /**
     * Precision and scale use {@code byte} (matching Rust FFI u8); the Delta spec limits both to
     * 38.
     */
    long visitDecimal(
        String name,
        byte precision,
        byte scale,
        boolean nullable,
        FieldMetadata metadata);

    /**
     * Create a struct field whose children are identified by {@code fieldIds}.
     * All IDs in {@code fieldIds} must have been returned by previous visit calls
     * and not yet consumed. The root schema is also created via this method
     * (the name of the root struct is ignored by the kernel).
     */
    long visitStruct(
        String name, long[] fieldIds, boolean nullable, FieldMetadata metadata);

    /**
     * Create an array field. The element type is identified by {@code elementTypeId},
     * which must have been returned by a previous visit call. The element's nullability
     * is inherited from the field referenced by {@code elementTypeId}.
     */
    long visitArray(
        String name, long elementTypeId, boolean nullable, FieldMetadata metadata);

    /**
     * Create a map field. The key and value types are identified by {@code keyTypeId}
     * and {@code valueTypeId}, which must have been returned by previous visit calls.
     * Map keys are never nullable; value nullability is inherited from the field
     * referenced by {@code valueTypeId}.
     */
    long visitMap(
        String name,
        long keyTypeId,
        long valueTypeId,
        boolean nullable,
        FieldMetadata metadata);

    /**
     * Create a variant field. The variant's internal structure is identified by
     * {@code variantStructId}, which must reference a struct field created by a
     * previous {@link #visitStruct} call.
     */
    long visitVariant(
        String name, long variantStructId, boolean nullable, FieldMetadata metadata);

    /**
     * Create a geometry field. {@code crs} must be in {@code AUTHORITY:CODE} form (e.g.
     * {@code OGC:CRS84}); the kernel rejects any other value with {@code InvalidGeoParamsError}.
     */
    long visitGeometry(
        String name, boolean nullable, String crs, FieldMetadata metadata);

    /**
     * Create a geography field. {@code crs} follows the same rule as {@link #visitGeometry}, and
     * {@code algorithm} must be one of
     * {@link io.delta.kernel.types.GeographyType#VALID_ALGORITHMS} (case-insensitive). The kernel
     * rejects other values with {@code InvalidGeoParamsError}.
     */
    long visitGeography(
        String name,
        boolean nullable,
        String crs,
        String algorithm,
        FieldMetadata metadata);
}

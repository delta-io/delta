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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.types.FieldMetadata;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import io.delta.unified_kernel.internal.ffi.UpcallGuard;
import io.delta.unified_kernel.internal.ffi.bindings.DeltaKernelLib;
import io.delta.kernel.visitor.schema.SchemaItemVisitor;
import io.delta.kernel.internal.schema.FieldMetadataConversions;

/** Converts Java field metadata before passing schema nodes to unified kernel. */
public final class JnrSchemaItemVisitor implements SchemaItemVisitor {
    private final io.delta.unified_kernel.internal.schema.SchemaItemVisitor delegate;

    public JnrSchemaItemVisitor(Pointer state) {
        this(new io.delta.unified_kernel.internal.ffi.SchemaItemVisitorAdapter(state));
    }

    JnrSchemaItemVisitor(Pointer state, UpcallGuard guard) {
        this(new io.delta.unified_kernel.internal.ffi.SchemaItemVisitorAdapter(state, guard));
    }

    JnrSchemaItemVisitor(Pointer state, Runtime runtime, DeltaKernelLib lib, UpcallGuard guard) {
        this(new io.delta.unified_kernel.internal.ffi.SchemaItemVisitorAdapter(
            state, runtime, lib, guard));
    }

    JnrSchemaItemVisitor(io.delta.unified_kernel.internal.schema.SchemaItemVisitor delegate) {
        this.delegate = delegate;
    }

    @Override
    public long visitString(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitString(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitLong(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitLong(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitInteger(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitInteger(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitShort(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitShort(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitByte(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitByte(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitFloat(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitFloat(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitDouble(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitDouble(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitBoolean(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitBoolean(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitBinary(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitBinary(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitDate(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitDate(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitTimestamp(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitTimestamp(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitTimestampNtz(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitTimestampNtz(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitIntervalYearMonth(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitIntervalYearMonth(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitIntervalDayTime(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitIntervalDayTime(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitVoid(
            String name,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitVoid(name, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitDecimal(
            String name,
            byte precision,
            byte scale,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitDecimal(name, precision, scale, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitStruct(
            String name,
            long[] fieldIds,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitStruct(name, fieldIds, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitArray(
            String name,
            long elementTypeId,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitArray(name, elementTypeId, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitMap(
            String name,
            long keyTypeId,
            long valueTypeId,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitMap(name, keyTypeId, valueTypeId, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitVariant(
            String name,
            long variantStructId,
            boolean nullable,
            FieldMetadata metadata) {
        return delegate.visitVariant(name, variantStructId, nullable, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitGeometry(
            String name,
            boolean nullable,
            String crs,
            FieldMetadata metadata) {
        return delegate.visitGeometry(name, nullable, crs, FieldMetadataConversions.toVisitorMetadata(metadata));
    }

    @Override
    public long visitGeography(
            String name,
            boolean nullable,
            String crs,
            String algorithm,
            FieldMetadata metadata) {
        return delegate.visitGeography(name, nullable, crs, algorithm, FieldMetadataConversions.toVisitorMetadata(metadata));
    }
}

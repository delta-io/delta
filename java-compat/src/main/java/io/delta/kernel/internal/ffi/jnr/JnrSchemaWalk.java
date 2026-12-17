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

import io.delta.kernel.types.StructType;

import jnr.ffi.Pointer;

import io.delta.unified_kernel.internal.ffi.bindings.DeltaKernelLib;
import io.delta.kernel.visitor.schema.KernelSchemaConstructor;
import io.delta.kernel.visitor.schema.SchemaConstructor;

import java.util.List;
import java.util.Map;

/**
 * Builds a Java schema from a kernel schema handle by driving the kernel's
 * {@code visit_schema} callbacks.
 *
 * <p>The handle stays the caller's to free: these methods borrow it.
 */
public final class JnrSchemaWalk {

    private JnrSchemaWalk() {}

    /** Walk a schema handle into the kernel's own {@link StructType}. */
    public static StructType walkSchema(Pointer schemaHandle, DeltaKernelLib lib) {
        return walkSchema(schemaHandle, lib, KernelSchemaConstructor.INSTANCE);
    }

    /**
     * Typed counterpart of {@link #walkSchema(Pointer, DeltaKernelLib)}: drives the
     * visit callbacks through a caller-supplied {@link SchemaConstructor}.
     *
     * <p>Each visited field also drives a {@code visit_metadata_map} call, which carries
     * the field's {@code FieldMetadata} (column-mapping IDs, physical names) through to the
     * constructor. Skip it and consumers of column-mapping metadata see empty metadata, then
     * fail at read time. Each value is typed from the kernel's {@code CMetadataValueKind} tag
     * before reaching the supplied constructor, so callers get the expected runtime types
     * (for example, a {@link Long} column-mapping id).
     */
    public static <S, F> S walkSchema(
            Pointer schemaHandle, DeltaKernelLib lib, SchemaConstructor<S, F> sc) {
        return io.delta.unified_kernel.internal.ffi.SchemaWalk.walkSchema(
            schemaHandle, lib, adapt(sc));
    }

    private static <S, F> io.delta.unified_kernel.internal.schema.SchemaConstructor<S, F> adapt(
            SchemaConstructor<S, F> constructor) {
        return new io.delta.unified_kernel.internal.schema.SchemaConstructor<>() {
            @Override
            public F constructField(String name,
                    io.delta.unified_kernel.internal.schema.DataType dataType,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructField(name,
                    io.delta.kernel.visitor.schema.DataType.valueOf(dataType.name()),
                    nullable, metadata);
            }

            @Override
            public F constructDecimal(String name, short precision, short scale,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructDecimal(
                    name, precision, scale, nullable, metadata);
            }

            @Override
            public F constructStruct(String name, List<F> fields,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructStruct(name, fields, nullable, metadata);
            }

            @Override
            public F constructArray(String name, F elementTypeField,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructArray(name, elementTypeField, nullable, metadata);
            }

            @Override
            public F constructMap(String name, F keyTypeField, F valueField,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructMap(
                    name, keyTypeField, valueField, nullable, metadata);
            }

            @Override
            public F constructGeometry(String name, String crs,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructGeometry(name, crs, nullable, metadata);
            }

            @Override
            public F constructGeography(String name, String crs, String algorithm,
                    boolean nullable, Map<String, Object> metadata) {
                return constructor.constructGeography(
                    name, crs, algorithm, nullable, metadata);
            }

            @Override
            public S constructSchema(List<F> fields) {
                return constructor.constructSchema(fields);
            }
        };
    }
}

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

import io.delta.unified_kernel.internal.ffi.UpcallGuard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.types.FieldMetadata;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import io.delta.unified_kernel.internal.ffi.bindings.DeltaKernelLib;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultBool;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultUsize;
import io.delta.unified_kernel.internal.ffi.bindings.MetadataPushVisitorFn;
import io.delta.kernel.util.JnrOnly;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@JnrOnly
class JnrSchemaItemVisitorMetadataTest {

    @Test
    void everyVisitorMethodRequiresFieldMetadata() {
        List<Method> visitorMethods = visitorMethods();

        assertFalse(visitorMethods.isEmpty());
        visitorMethods.forEach(
            method -> {
                assertTrue(
                    Arrays.stream(method.getParameterTypes())
                        .anyMatch(FieldMetadata.class::equals),
                    method.toString());
                assertFalse(method.isAnnotationPresent(Deprecated.class), method.toString());
            });
    }

    @Test
    void passesCapturedMetadataToEveryFieldShimShape() {
        Runtime runtime = Runtime.getSystemRuntime();
        List<String> fieldCalls = new ArrayList<>();
        List<String> metadataCalls = new ArrayList<>();
        AtomicLong nextId = new AtomicLong(1L);
        DeltaKernelLib lib =
            (DeltaKernelLib)
                Proxy.newProxyInstance(
                    DeltaKernelLib.class.getClassLoader(),
                    new Class<?>[] {DeltaKernelLib.class},
                    (proxy, method, args) -> {
                        if (method.getName().startsWith("kernel_visit_metadata_")) {
                            metadataCalls.add(method.getName());
                            ExternResultBool result = (ExternResultBool) args[args.length - 1];
                            result.tag.set(ExternResultBool.TAG_OK);
                            result.body.set(1L);
                            return null;
                        }
                        if (method.getName().startsWith("kernel_visit_field_")) {
                            fieldCalls.add(method.getName());
                            MetadataPushVisitorFn metadataVisitor =
                                findArgument(args, MetadataPushVisitorFn.class);
                            Pointer metadataContext = argumentAfter(args, metadataVisitor);
                            assertNull(metadataContext);
                            assertTrue(metadataVisitor.call(null, Pointer.wrap(runtime, 2L)));
                            ExternResultUsize result =
                                (ExternResultUsize) args[args.length - 1];
                            result.tag.set(ExternResultUsize.TAG_OK);
                            result.body.set(nextId.getAndIncrement());
                            return null;
                        }
                        throw new UnsupportedOperationException(method.getName());
                    });
        UpcallGuard guard = new UpcallGuard();
        JnrSchemaItemVisitor visitor =
            new JnrSchemaItemVisitor(Pointer.wrap(runtime, 1L), runtime, lib, guard);

        FieldMetadata metadata = FieldMetadata.builder().putLong("id", 1L).build();
        visitEveryFieldShape(visitor, metadata);

        assertEquals(
            15, fieldCalls.stream().filter("kernel_visit_field_primitive"::equals).count());
        assertEquals(
             List.of(
                 "kernel_visit_field_decimal",
                 "kernel_visit_field_struct",
                 "kernel_visit_field_array",
                 "kernel_visit_field_map",
                 "kernel_visit_field_variant",
                 "kernel_visit_field_geometry",
                 "kernel_visit_field_geography"),
            fieldCalls.subList(15, fieldCalls.size()));
        assertEquals(visitorMethods().size(), metadataCalls.size());
    }

    @Test
    void omitsMetadataCallbackForEmptyMetadata() {
        Runtime runtime = Runtime.getSystemRuntime();
        List<String> fieldCalls = new ArrayList<>();
        AtomicLong nextId = new AtomicLong(1L);
        DeltaKernelLib lib =
            (DeltaKernelLib)
                Proxy.newProxyInstance(
                    DeltaKernelLib.class.getClassLoader(),
                    new Class<?>[] {DeltaKernelLib.class},
                    (proxy, method, args) -> {
                        if (method.getName().startsWith("kernel_visit_metadata_")) {
                            throw new AssertionError("Unexpected metadata insertion");
                        }
                        if (method.getName().startsWith("kernel_visit_field_")) {
                            fieldCalls.add(method.getName());
                            assertNull(args[args.length - 4]);
                            assertNull(args[args.length - 3]);
                            ExternResultUsize result =
                                (ExternResultUsize) args[args.length - 1];
                            result.tag.set(ExternResultUsize.TAG_OK);
                            result.body.set(nextId.getAndIncrement());
                            return null;
                        }
                        throw new UnsupportedOperationException(method.getName());
                    });
        UpcallGuard guard = new UpcallGuard();
        JnrSchemaItemVisitor visitor =
            new JnrSchemaItemVisitor(Pointer.wrap(runtime, 1L), runtime, lib, guard);

        visitEveryFieldShape(visitor, FieldMetadata.empty());

        assertEquals(visitorMethods().size(), fieldCalls.size());
    }

    private static List<Method> visitorMethods() {
        return Arrays.stream(io.delta.kernel.visitor.schema.SchemaItemVisitor.class.getDeclaredMethods())
            .filter(method -> method.getName().startsWith("visit"))
            .toList();
    }

    private static void visitEveryFieldShape(
            JnrSchemaItemVisitor visitor, FieldMetadata metadata) {
        visitor.visitString("string", true, metadata);
        visitor.visitLong("long", true, metadata);
        visitor.visitInteger("integer", true, metadata);
        visitor.visitShort("short", true, metadata);
        visitor.visitByte("byte", true, metadata);
        visitor.visitFloat("float", true, metadata);
        visitor.visitDouble("double", true, metadata);
        visitor.visitBoolean("boolean", true, metadata);
        visitor.visitBinary("binary", true, metadata);
        visitor.visitDate("date", true, metadata);
        visitor.visitTimestamp("timestamp", true, metadata);
        visitor.visitTimestampNtz("timestampNtz", true, metadata);
        visitor.visitIntervalYearMonth("intervalYearMonth", true, metadata);
        visitor.visitIntervalDayTime("intervalDayTime", true, metadata);
        visitor.visitVoid("void", true, metadata);
        visitor.visitDecimal("decimal", (byte) 10, (byte) 2, true, metadata);
        visitor.visitStruct("struct", new long[] {1L}, true, metadata);
        visitor.visitArray("array", 1L, true, metadata);
        visitor.visitMap("map", 1L, 2L, true, metadata);
        visitor.visitVariant("variant", 1L, true, metadata);
        visitor.visitGeometry("geometry", true, "EPSG:4326", metadata);
        visitor.visitGeography("geography", false, "EPSG:4326", "vincenty", metadata);
    }

    private static <T> T findArgument(Object[] args, Class<T> type) {
        for (Object argument : args) {
            if (type.isInstance(argument)) {
                return type.cast(argument);
            }
        }
        throw new AssertionError("Missing argument of type " + type.getName());
    }

    private static Pointer argumentAfter(Object[] args, Object target) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i] == target) {
                return (Pointer) args[i + 1];
            }
        }
        throw new AssertionError("Missing argument after " + target);
    }
}

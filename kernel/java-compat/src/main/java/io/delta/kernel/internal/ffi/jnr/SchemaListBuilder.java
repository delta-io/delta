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

import io.delta.kernel.internal.schema.FieldMetadataConversions;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.IntervalDayTimeType;
import io.delta.kernel.types.IntervalYearMonthType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.types.VoidType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * State machine that builds a {@link StructType} from the kernel's
 * {@code visit_schema} callback events.
 *
 * <p>The kernel's visitor pattern works as follows:
 * <ol>
 *   <li>Engine allocates a list and returns its id (see {@link #allocateList}).
 *   <li>For each field in the schema, the kernel calls {@link #addField} with
 *       the type kind, the id of the list this field belongs to (sibling list),
 *       and -- for complex types -- the child list id (already populated, since
 *       the kernel walks children before parents).
 *   <li>{@link #buildResult} retrieves the populated top-level list and wraps
 *       it in a {@link StructType}.
 * </ol>
 *
 * <p>Backends supply backend-specific callbacks that translate the native
 * visitor invocations into calls on this builder. These kind constants are
 * canonical; backend dispatch tables (e.g. the JNR shim's
 * {@code NATIVE_SCHEMA_KIND_*} macros in {@code kernel_helpers.c}) must mirror
 * them exactly.
 */
public final class SchemaListBuilder {

    /** Canonical kind constants -- backend dispatch tables must mirror these. */
    public static final int KIND_STRUCT        = 0;
    public static final int KIND_ARRAY         = 1;
    public static final int KIND_MAP           = 2;
    public static final int KIND_DECIMAL       = 3;
    public static final int KIND_STRING        = 4;
    public static final int KIND_LONG          = 5;
    public static final int KIND_INTEGER       = 6;
    public static final int KIND_SHORT         = 7;
    public static final int KIND_BYTE          = 8;
    public static final int KIND_FLOAT         = 9;
    public static final int KIND_DOUBLE        = 10;
    public static final int KIND_BOOLEAN       = 11;
    public static final int KIND_BINARY        = 12;
    public static final int KIND_DATE          = 13;
    public static final int KIND_TIMESTAMP     = 14;
    public static final int KIND_TIMESTAMP_NTZ = 15;
    public static final int KIND_VARIANT       = 16;
    public static final int KIND_VOID          = 17;
    public static final int KIND_INTERVAL_YEAR_MONTH = 18;
    public static final int KIND_INTERVAL_DAY_TIME   = 19;
    public static final int KIND_GEOMETRY      = 20;
    public static final int KIND_GEOGRAPHY     = 21;
    /** Known native visitor kind that this backend cannot represent. */
    public static final int KIND_USER_DEFINED  = 22;

    private final HashMap<Long, ArrayList<StructField>> lists = new HashMap<>();
    private long nextId = 0;

    /**
     * Allocate a new field list and return its engine-side id. The kernel uses
     * the id later to identify which list a {@code visit_<type>} adds to.
     */
    public long allocateList(long reserve) {
        long id = nextId++;
        int cap = (reserve > 0 && reserve < Integer.MAX_VALUE) ? (int) reserve : 0;
        lists.put(id, new ArrayList<>(cap));
        return id;
    }

    /**
     * Append a field to the list identified by {@code siblingListId}. For complex
     * types ({@link #KIND_STRUCT}, {@link #KIND_ARRAY}, {@link #KIND_MAP}) the
     * child list at {@code childListId} must already be populated; for
     * {@link #KIND_DECIMAL} {@code precision} and {@code scale} are meaningful; for
     * {@link #KIND_GEOMETRY} and {@link #KIND_GEOGRAPHY} {@code crs} is meaningful; for
     * {@link #KIND_GEOGRAPHY} {@code algorithm} is meaningful.
     *
     * <p>{@code metadata} carries the field's {@code FieldMetadata}, with each value
     * already in its concrete Java form ({@link Long}, {@link Boolean}, {@link String}, or a
     * {@link Map}/{@link java.util.List} structure for a JSON-tagged value); the FFI delivery
     * path derives these from the kernel's {@code CMetadataValueKind} tag. Pass {@code null} or
     * an empty map for fields without metadata.
     */
    public void addField(
            int kind,
            long siblingListId,
            String name,
            boolean nullable,
            Map<String, Object> metadata,
            long childListId,
            int precision,
            int scale,
            String crs,
            String algorithm) {
        DataType type = buildDataType(kind, childListId, precision, scale, crs, algorithm);
        FieldMetadata fieldMetadata = toFieldMetadata(metadata);
        lists.computeIfAbsent(siblingListId, k -> new ArrayList<>())
             .add(new StructField(name, type, nullable, fieldMetadata));
    }

    /**
     * Retrieve the top-level list (the kernel returns its id from {@code visit_schema})
     * and wrap it in a {@link StructType}. Called once per visitor traversal.
     */
    public StructType buildResult(long topListId) {
        ArrayList<StructField> rootFields = lists.get(topListId);
        return new StructType(rootFields != null ? rootFields : new ArrayList<>());
    }

    private DataType buildDataType(
            int kind, long childListId, int precision, int scale, String crs, String algorithm) {
        switch (kind) {
            case KIND_STRING:        return StringType.STRING;
            case KIND_LONG:          return LongType.LONG;
            case KIND_INTEGER:       return IntegerType.INTEGER;
            case KIND_SHORT:         return ShortType.SHORT;
            case KIND_BYTE:          return ByteType.BYTE;
            case KIND_FLOAT:         return FloatType.FLOAT;
            case KIND_DOUBLE:        return DoubleType.DOUBLE;
            case KIND_BOOLEAN:       return BooleanType.BOOLEAN;
            case KIND_BINARY:        return BinaryType.BINARY;
            case KIND_DATE:          return DateType.DATE;
            case KIND_TIMESTAMP:     return TimestampType.TIMESTAMP;
            case KIND_TIMESTAMP_NTZ: return TimestampNTZType.TIMESTAMP_NTZ;
            case KIND_VARIANT:       return VariantType.VARIANT;
            case KIND_VOID:          return VoidType.VOID;
            case KIND_INTERVAL_YEAR_MONTH:
                return IntervalYearMonthType.INTERVAL_YEAR_MONTH;
            case KIND_INTERVAL_DAY_TIME:
                return IntervalDayTimeType.INTERVAL_DAY_TIME;
            case KIND_GEOMETRY:      return GeometryType.ofCRS(crs);
            case KIND_GEOGRAPHY:     return new GeographyType(crs, algorithm);
            case KIND_USER_DEFINED:
                throw new UnsupportedOperationException(
                    "User-defined schema types are unsupported by the JNR backend");
            case KIND_DECIMAL:       return new DecimalType(precision, scale);
            case KIND_STRUCT:
                return new StructType(takeList(childListId));
            case KIND_ARRAY: {
                ArrayList<StructField> child = takeList(childListId);
                if (child.isEmpty()) {
                    throw new IllegalStateException(
                        "ARRAY kind expected a 1-element child list, got 0");
                }
                StructField elem = child.get(0);
                return new ArrayType(elem.getDataType(), elem.isNullable());
            }
            case KIND_MAP: {
                ArrayList<StructField> child = takeList(childListId);
                if (child.size() != 2) {
                    throw new IllegalStateException(
                        "MAP kind expected a 2-element child list, got " + child.size());
                }
                StructField keyField = child.get(0);
                StructField valField = child.get(1);
                return new MapType(keyField.getDataType(), valField.getDataType(),
                                   valField.isNullable());
            }
            default:
                throw new IllegalStateException(
                    "SchemaListBuilder: unknown kind code " + kind);
        }
    }

    /**
     * Build kernel {@link FieldMetadata} from the schema-visitor metadata map.
     */
    private static FieldMetadata toFieldMetadata(Map<String, Object> metadata) {
        return FieldMetadataConversions.fromVisitorMetadata(metadata);
    }

    /**
     * Returns an unmodifiable empty metadata map. Convenience for callers that
     * have no metadata source (e.g. unit tests building a synthetic schema).
     */
    public static Map<String, Object> emptyMetadata() {
        return Collections.emptyMap();
    }

    private ArrayList<StructField> takeList(long id) {
        ArrayList<StructField> child = lists.remove(id);
        if (child == null) {
            // A missing list id means the kernel emitted a complex-type field
            // referencing a child list the engine never allocated. Returning an
            // empty list silently produced a malformed StructType / ArrayType /
            // MapType downstream; throwing here makes the protocol breach
            // explicit at the right call site.
            throw new IllegalStateException(
                "SchemaListBuilder: missing child list id=" + id
                    + " (current ids: " + lists.keySet() + ")");
        }
        return child;
    }
}

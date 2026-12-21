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

package io.delta.kernel.internal.actions;

import static io.delta.kernel.internal.util.InternalUtils.requireNonNull;
import static java.util.stream.Collectors.toMap;

import io.delta.kernel.data.Row;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.IntStream;

/**
 * Descriptor for a deletion vector: storage type, path or inline data, offset, size, and
 * cardinality.
 */
public final class DeletionVectorDescriptor {

    public static DeletionVectorDescriptor fromRow(Row row) {
        if (row == null) {
            return null;
        }

        final String storageType = requireNonNull(row, 0, "storageType").getString(0);
        final String pathOrInlineDv = requireNonNull(row, 1, "pathOrInlineDv").getString(1);
        final Optional<Integer> offset =
            Optional.ofNullable(row.isNullAt(2) ? null : row.getInt(2));
        final int sizeInBytes = requireNonNull(row, 3, "sizeInBytes").getInt(3);
        final long cardinality = requireNonNull(row, 4, "cardinality").getLong(4);

        return new DeletionVectorDescriptor(
            storageType, pathOrInlineDv, offset, sizeInBytes, cardinality);
    }

    public static final String PATH_DV_MARKER = "p";
    public static final String INLINE_DV_MARKER = "i";
    public static final String UUID_DV_MARKER = "u";

    public static final StructType READ_SCHEMA =
        new StructType()
            .add("storageType", StringType.STRING, false /* nullable*/)
            .add("pathOrInlineDv", StringType.STRING, false /* nullable*/)
            .add("offset", IntegerType.INTEGER, true /* nullable*/)
            .add("sizeInBytes", IntegerType.INTEGER, false /* nullable*/)
            .add("cardinality", LongType.LONG, false /* nullable*/);

    private static final Map<String, Integer> COL_NAME_TO_ORDINAL =
        IntStream.range(0, READ_SCHEMA.length())
            .boxed()
            .collect(toMap(i -> READ_SCHEMA.at(i).getName(), i -> i));

    private final String storageType;
    private final String pathOrInlineDv;
    private final Optional<Integer> offset;
    private final int sizeInBytes;
    private final long cardinality;

    public DeletionVectorDescriptor(
            String storageType,
            String pathOrInlineDv,
            Optional<Integer> offset,
            int sizeInBytes,
            long cardinality) {
        this.storageType = storageType;
        this.pathOrInlineDv = pathOrInlineDv;
        this.offset = offset == null ? Optional.empty() : offset;
        this.sizeInBytes = sizeInBytes;
        this.cardinality = cardinality;
    }

    public static DeletionVectorDescriptor fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new DeletionVectorDescriptor(
            javaKernel.getStorageType(),
            javaKernel.getPathOrInlineDv(),
            javaKernel.getOffset(),
            javaKernel.getSizeInBytes(),
            javaKernel.getCardinality());
    }

    public kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor toJavaKernel() {
        return new kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor(
            storageType, pathOrInlineDv, offset, sizeInBytes, cardinality);
    }

    public String getStorageType() {
        return storageType;
    }

    public String getPathOrInlineDv() {
        return pathOrInlineDv;
    }

    public Optional<Integer> getOffset() {
        return offset;
    }

    public int getSizeInBytes() {
        return sizeInBytes;
    }

    public long getCardinality() {
        return cardinality;
    }

    /** Stable unique identity for deduplication across {@code AddFile} actions. */
    public String getUniqueId() {
        String uniqueFileId = storageType + pathOrInlineDv;
        if (offset.isPresent()) {
            return uniqueFileId + "@" + offset.get();
        }
        return uniqueFileId;
    }

    /**
     * Serialize this descriptor to a base64-encoded string.
     */
    public String serializeToBase64() {
        try (ByteArrayOutputStream bs = new ByteArrayOutputStream();
                DataOutputStream ds = new DataOutputStream(bs)) {
            ds.writeLong(cardinality);
            ds.writeInt(sizeInBytes);

            byte[] storageTypeBytes = storageType.getBytes();
            if (storageTypeBytes.length != 1) {
                throw new IllegalArgumentException(
                    "Storage type must be 1 byte: " + storageType);
            }
            ds.writeByte(storageTypeBytes[0]);

            if (!INLINE_DV_MARKER.equals(storageType)) {
                if (!offset.isPresent()) {
                    throw new IllegalArgumentException("Non-inline DV must have offset");
                }
                ds.writeInt(offset.get());
            }

            ds.writeUTF(pathOrInlineDv);
            return Base64.getEncoder().encodeToString(bs.toByteArray());
        } catch (IOException e) {
            throw new KernelException("Failed to serialize DeletionVectorDescriptor", e);
        }
    }

    public boolean isInline() {
        return INLINE_DV_MARKER.equals(storageType);
    }

    public boolean isOnDisk() {
        return !isInline();
    }

    /** @return Row representation of this deletion vector descriptor */
    public Row toRow() {
        Map<Integer, Object> fieldMap = new HashMap<>();

        fieldMap.put(COL_NAME_TO_ORDINAL.get("storageType"), storageType);
        fieldMap.put(COL_NAME_TO_ORDINAL.get("pathOrInlineDv"), pathOrInlineDv);

        // Only add offset if it's present
        if (offset.isPresent()) {
            fieldMap.put(COL_NAME_TO_ORDINAL.get("offset"), offset.get());
        }
        // If offset is not present, the field remains null in the map

        fieldMap.put(COL_NAME_TO_ORDINAL.get("sizeInBytes"), sizeInBytes);
        fieldMap.put(COL_NAME_TO_ORDINAL.get("cardinality"), cardinality);

        return new GenericRow(READ_SCHEMA, fieldMap);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DeletionVectorDescriptor)) {
            return false;
        }
        DeletionVectorDescriptor other = (DeletionVectorDescriptor) o;
        return sizeInBytes == other.sizeInBytes
            && cardinality == other.cardinality
            && Objects.equals(storageType, other.storageType)
            && Objects.equals(pathOrInlineDv, other.pathOrInlineDv)
            && Objects.equals(offset, other.offset);
    }

    @Override
    public int hashCode() {
        return Objects.hash(storageType, pathOrInlineDv, offset, sizeInBytes, cardinality);
    }

    @Override
    public String toString() {
        return String.format(
            "DeletionVectorDescriptor(storageType=%s, pathOrInlineDv=%s, offset=%s, "
                + "sizeInBytes=%s, cardinality=%s)",
            storageType, pathOrInlineDv, offset, sizeInBytes, cardinality);
    }
}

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

package io.delta.kernel.internal.arrow;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;

import io.delta.kernel.util.JnrOnly;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link ArrowColumnVector} maps and reads the scalar Arrow types that appear in real
 * Delta scan schemas (date, timestamp, floating point, small integers, binary), as exercised by
 * date-heavy workloads such as TPC-DS on the JNR backend.
 *
 * <p>Each Arrow vector is closed (try-with-resources) alongside the allocator: Arrow's
 * {@code RootAllocator.close()} asserts all child buffers were freed, so a leaked vector fails the
 * test with "Memory was leaked by query".
 */
@JnrOnly
public class ArrowColumnVectorTypeTest {

    @Test
    public void testDateDayMapsToDateAndReadsDaysViaGetInt() {
        try (BufferAllocator allocator = new RootAllocator();
                DateDayVector v = new DateDayVector("d", allocator)) {
            v.allocateNew(2);
            v.set(0, 19000); // days since epoch
            v.set(1, 20123);
            v.setValueCount(2);
            ArrowColumnVector col = new ArrowColumnVector(v);
            assertEquals(DateType.DATE, col.getDataType());
            assertEquals(19000, col.getInt(0));
            assertEquals(20123, col.getInt(1));
        }
    }

    @Test
    public void testTimestampWithZoneMapsToTimestampAndReadsMicrosViaGetLong() {
        try (BufferAllocator allocator = new RootAllocator();
                TimeStampMicroTZVector v = new TimeStampMicroTZVector("ts", allocator, "UTC")) {
            v.allocateNew(1);
            v.set(0, 1_700_000_000_000_000L); // micros since epoch
            v.setValueCount(1);
            ArrowColumnVector col = new ArrowColumnVector(v);
            assertEquals(TimestampType.TIMESTAMP, col.getDataType());
            assertEquals(1_700_000_000_000_000L, col.getLong(0));
        }
    }

    @Test
    public void testTimestampNoZoneMapsToTimestampNtz() {
        try (BufferAllocator allocator = new RootAllocator();
                TimeStampMicroVector v = new TimeStampMicroVector("ts_ntz", allocator)) {
            v.allocateNew(1);
            v.set(0, 42L);
            v.setValueCount(1);
            ArrowColumnVector col = new ArrowColumnVector(v);
            assertEquals(TimestampNTZType.TIMESTAMP_NTZ, col.getDataType());
            assertEquals(42L, col.getLong(0));
        }
    }

    @Test
    public void testFloat() {
        try (BufferAllocator allocator = new RootAllocator();
                Float4Vector f = new Float4Vector("f", allocator)) {
            f.allocateNew(1);
            f.set(0, 1.5f);
            f.setValueCount(1);
            ArrowColumnVector fcol = new ArrowColumnVector(f);
            assertEquals(FloatType.FLOAT, fcol.getDataType());
            assertEquals(1.5f, fcol.getFloat(0));
        }
    }

    @Test
    public void testDouble() {
        try (BufferAllocator allocator = new RootAllocator();
                Float8Vector d = new Float8Vector("d", allocator)) {
            d.allocateNew(1);
            d.set(0, 2.25d);
            d.setValueCount(1);
            ArrowColumnVector dcol = new ArrowColumnVector(d);
            assertEquals(DoubleType.DOUBLE, dcol.getDataType());
            assertEquals(2.25d, dcol.getDouble(0));
        }
    }

    @Test
    public void testByte() {
        try (BufferAllocator allocator = new RootAllocator();
                TinyIntVector b = new TinyIntVector("b", allocator)) {
            b.allocateNew(1);
            b.set(0, (byte) 7);
            b.setValueCount(1);
            ArrowColumnVector bcol = new ArrowColumnVector(b);
            assertEquals(ByteType.BYTE, bcol.getDataType());
            assertEquals((byte) 7, bcol.getByte(0));
        }
    }

    @Test
    public void testShort() {
        try (BufferAllocator allocator = new RootAllocator();
                SmallIntVector s = new SmallIntVector("s", allocator)) {
            s.allocateNew(1);
            s.set(0, (short) 300);
            s.setValueCount(1);
            ArrowColumnVector scol = new ArrowColumnVector(s);
            assertEquals(ShortType.SHORT, scol.getDataType());
            assertEquals((short) 300, scol.getShort(0));
        }
    }

    @Test
    public void testBinary() {
        try (BufferAllocator allocator = new RootAllocator();
                VarBinaryVector v = new VarBinaryVector("bin", allocator)) {
            v.allocateNew();
            byte[] payload = {1, 2, 3, 4};
            v.setSafe(0, payload);
            v.setValueCount(1);
            ArrowColumnVector col = new ArrowColumnVector(v);
            assertEquals(BinaryType.BINARY, col.getDataType());
            assertArrayEquals(payload, col.getBinary(0));
        }
    }

    @Test
    public void testSlicedViewReadsCorrectRows() {
        try (BufferAllocator allocator = new RootAllocator();
                Float8Vector d = new Float8Vector("d", allocator)) {
            d.allocateNew(4);
            d.set(0, 10d);
            d.set(1, 11d);
            d.set(2, 12d);
            d.set(3, 13d);
            d.setValueCount(4);
            // View rows [2, 4): a sliced ArrowColumnVector must offset reads.
            ArrowColumnVector col = new ArrowColumnVector(d, 2, 2);
            assertEquals(2, col.getSize());
            assertEquals(12d, col.getDouble(0));
            assertEquals(13d, col.getDouble(1));
        }
    }
}

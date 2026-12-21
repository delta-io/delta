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

package io.delta.kernel.internal.util;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.fs.Path;
import java.net.URI;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;

/** Internal utility helpers shared across the kernel implementation. */
public final class InternalUtils {

    private InternalUtils() {}

    /** Utility method to get the number of days since epoch this given date is. */
    public static int daysSinceEpoch(Date date) {
        LocalDate localDate = date.toLocalDate();
        return (int) localDate.toEpochDay();
    }

    /**
     * Utility method to get the number of microseconds since the unix epoch for the given
     * timestamp interpreted in UTC.
     */
    public static long microsSinceEpoch(Timestamp timestamp) {
        LocalDateTime localTimestamp = timestamp.toLocalDateTime();
        return TimestampUtils.toEpochMicros(localTimestamp);
    }

    public static Row requireNonNull(Row row, int ordinal, String columnName) {
        if (row.isNullAt(ordinal)) {
            throw new IllegalArgumentException(
                "Expected a non-null value for column: " + columnName);
        }
        return row;
    }

    public static ColumnVector requireNonNull(ColumnVector vector, int rowId, String columnName) {
        if (vector.isNullAt(rowId)) {
            throw new IllegalArgumentException(
                "Expected a non-null value for column: " + columnName);
        }
        return vector;
    }

    /**
     * Relativize the given child path with respect to the given root URI. If the child path is
     * already a relative path, it is returned as is.
     *
     * @param child
     * @param root Root directory as URI. Relativization is done with respect to this root. The
     *     relativize operation requires conversion to URI, so the caller is expected to convert
     *     the root directory to URI once and use it for relativizing for multiple child paths.
     * @return
     */
    public static Path relativizePath(Path child, URI root) {
        if (child.isAbsolute()) {
            return new Path(root.relativize(child.toUri()));
        }
        return child;
    }
}

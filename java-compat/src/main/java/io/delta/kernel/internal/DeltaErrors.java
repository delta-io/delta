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

package io.delta.kernel.internal;

import static java.lang.String.format;

import io.delta.kernel.exceptions.InvalidConfigurationValueException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.UnknownConfigurationException;
import io.delta.kernel.exceptions.UnsupportedProtocolVersionException;
import io.delta.kernel.exceptions.UnsupportedTableFeatureException;
import io.delta.kernel.types.DataType;
import java.time.Instant;
import java.util.Set;

/**
 * Factory methods for Kernel exceptions.
 *
 * <p>Standalone port of the Java kernel's {@code io.delta.kernel.internal.DeltaErrors}. Only the
 * error factories needed by the standalone schema-serde path are ported here; the full reference
 * class carries many more.
 */
public final class DeltaErrors {

    private DeltaErrors() {}

    public static KernelException cannotModifyTableProperty(String key) {
        String msg =
            format("The Delta table property '%s' is an internal property and cannot be updated.",
                key);
        return new KernelException(msg);
    }

    public static KernelException unknownConfigurationException(String confKey) {
        return new UnknownConfigurationException(confKey);
    }

    public static KernelException invalidConfigurationValueException(
        String key, String value, String helpMessage) {
        return new InvalidConfigurationValueException(key, value, helpMessage);
    }

    // == Time-travel exceptions ================================================

    public static KernelException timestampAfterLatestCommit(
        String tablePath, long providedTimestamp, long commitTimestamp, long commitVersion) {
        String message =
            format(
                "%s: The provided timestamp %s ms (%s) is after the latest available version %s. "
                    + "Please use a timestamp less than or equal to %s ms (%s).",
                tablePath, providedTimestamp, Instant.ofEpochMilli(providedTimestamp),
                commitVersion, commitTimestamp, Instant.ofEpochMilli(commitTimestamp));
        return new KernelException(message);
    }

    public static KernelException timestampBeforeFirstAvailableCommit(
        String tablePath, long providedTimestamp, long commitTimestamp, long commitVersion) {
        String message =
            format(
                "%s: The provided timestamp %s ms (%s) is before the earliest available version "
                    + "%s. Please use a timestamp greater than or equal to %s ms (%s).",
                tablePath, providedTimestamp, Instant.ofEpochMilli(providedTimestamp),
                commitVersion, commitTimestamp, Instant.ofEpochMilli(commitTimestamp));
        return new KernelException(message);
    }

    // == Protocol / table-feature exceptions ===================================

    public static UnsupportedProtocolVersionException unsupportedReaderProtocol(
        String tablePath, int minReaderVersion, int minWriterVersion) {
        return new UnsupportedProtocolVersionException(
            tablePath,
            minReaderVersion,
            minWriterVersion,
            UnsupportedProtocolVersionException.ProtocolVersionType.READER);
    }

    public static UnsupportedProtocolVersionException unsupportedWriterProtocol(
        String tablePath, int minReaderVersion, int minWriterVersion) {
        return new UnsupportedProtocolVersionException(
            tablePath,
            minReaderVersion,
            minWriterVersion,
            UnsupportedProtocolVersionException.ProtocolVersionType.WRITER);
    }

    public static UnsupportedTableFeatureException unsupportedTableFeature(String feature) {
        String message =
            format(
                "Unsupported Delta table feature: table requires feature \"%s\" "
                    + "which is unsupported by this version of Delta Kernel.",
                feature);
        return new UnsupportedTableFeatureException(null, feature, message);
    }

    public static UnsupportedTableFeatureException unsupportedReaderFeatures(
        String tablePath, Set<String> readerFeatures) {
        String message =
            format(
                "Unsupported Delta reader features: table `%s` requires reader table features "
                    + "[%s] which is unsupported by this version of Delta Kernel.",
                tablePath, String.join(", ", readerFeatures));
        return new UnsupportedTableFeatureException(tablePath, readerFeatures, message);
    }

    public static UnsupportedTableFeatureException unsupportedWriterFeatures(
        String tablePath, Set<String> writerFeatures) {
        String message =
            format(
                "Unsupported Delta writer features: table `%s` requires writer table features "
                    + "[%s] which is unsupported by this version of Delta Kernel.",
                tablePath, String.join(", ", writerFeatures));
        return new UnsupportedTableFeatureException(tablePath, writerFeatures, message);
    }

    // == Statistics exceptions =================================================

    public static KernelException unsupportedStatsDataType(DataType dataType) {
        return new KernelException(
            "Kernel doesn't support writing stats data of type: " + dataType);
    }

    public static KernelException statsTypeMismatch(
        String fieldName, DataType expected, DataType actual) {
        String msgFormat =
            "Type mismatch for field '%s' when writing statistics: expected %s, but found %s";
        return new KernelException(format(msgFormat, fieldName, expected, actual));
    }
}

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

import static io.delta.kernel.internal.util.VectorUtils.stringStringMapValue;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toMap;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.*;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

/**
 * Delta log action representing a commit information action. According to the Delta protocol there
 * isn't any specific schema for this action, but we use the following schema:
 *
 * <ul>
 *   <li>inCommitTimestamp: Long - A monotonically increasing timestamp that represents the time
 *       since epoch in milliseconds when the commit write was started
 *   <li>timestamp: Long - Milliseconds since epoch UTC of when this commit happened
 *   <li>engineInfo: String - Engine that made this commit
 *   <li>operation: String - Operation (e.g. insert, delete, merge etc.)
 *   <li>operationParameters: Map(String, String) - each operation depending upon the type may add
 *       zero or more parameters about the operation. E.g. when creating a table `partitionBy` key
 *       with list of partition columns is added.
 *   <li>isBlindAppend: Boolean - Is this commit a blind append?
 *   <li>txnId: String - a unique transaction id of this commit
 * </ul>
 *
 * The Delta-Spark connector adds lot more fields to this action. We can add them as needed.
 */
public class CommitInfo {

    //////////////////////////////////
    // Static variables and methods //
    //////////////////////////////////

    public static final StructType FULL_SCHEMA =
        new StructType()
            .add("inCommitTimestamp", LongType.LONG, true /* nullable */)
            .add("timestamp", LongType.LONG)
            .add("engineInfo", StringType.STRING)
            .add("operation", StringType.STRING)
            .add(
                "operationParameters",
                new MapType(StringType.STRING, StringType.STRING, true /* nullable */))
            .add("isBlindAppend", BooleanType.BOOLEAN, true /* nullable */)
            .add("txnId", StringType.STRING)
            .add(
                "operationMetrics",
                new MapType(StringType.STRING, StringType.STRING, true /* nullable */));

    private static final Map<String, Integer> COL_NAME_TO_ORDINAL =
        IntStream.range(0, FULL_SCHEMA.length())
            .boxed()
            .collect(toMap(i -> FULL_SCHEMA.at(i).getName(), i -> i));

    /**
     * Decode a {@code CommitInfo} from a {@code commitInfo} struct column vector + row index,
     * resolving the struct's children by NAME rather than by fixed ordinal. Returns {@code null}
     * if the row is null.
     *
     * <p>The FFI (JNR) backend's Rust kernel emits {@code commitInfo} children in a different order
     * than the JVM kernel's positional reader expects, so a name-based read is required to stay
     * correct without reordering the underlying batch. Name lookup is also correct for the JVM
     * backend's native ordering, so both backends share this path. Fields the Rust kernel does not
     * emit (e.g. {@code operationMetrics}) resolve to absent and default to empty.
     */
    public static CommitInfo fromColumnVector(ColumnVector vector, int rowId) {
        if (vector == null || vector.isNullAt(rowId)) {
            return null;
        }
        StructType schema = (StructType) vector.getDataType();
        return new CommitInfo(
            optLong(vector, schema, "inCommitTimestamp", rowId),
            requiredLong(vector, schema, "timestamp", rowId),
            optString(vector, schema, "engineInfo", rowId),
            optString(vector, schema, "operation", rowId),
            map(vector, schema, "operationParameters", rowId),
            optBool(vector, schema, "isBlindAppend", rowId),
            optString(vector, schema, "txnId", rowId),
            map(vector, schema, "operationMetrics", rowId));
    }

    /** Child vector for {@code name}, or {@code null} if the schema has no such field. */
    private static ColumnVector child(ColumnVector vector, StructType schema, String name) {
        int idx = schema.indexOf(name);
        return idx < 0 ? null : vector.getChild(idx);
    }

    private static long requiredLong(ColumnVector v, StructType s, String name, int rowId) {
        ColumnVector c = child(v, s, name);
        if (c == null || c.isNullAt(rowId)) {
            throw new IllegalArgumentException(
                "CommitInfo is missing required " + name + " field");
        }
        return c.getLong(rowId);
    }

    private static Optional<Long> optLong(ColumnVector v, StructType s, String name, int rowId) {
        ColumnVector c = child(v, s, name);
        return (c == null || c.isNullAt(rowId)) ? Optional.empty() : Optional.of(c.getLong(rowId));
    }

    private static Optional<String> optString(
            ColumnVector v, StructType s, String name, int rowId) {
        ColumnVector c = child(v, s, name);
        return (c == null || c.isNullAt(rowId))
            ? Optional.empty()
            : Optional.of(c.getString(rowId));
    }

    private static Optional<Boolean> optBool(
            ColumnVector v, StructType s, String name, int rowId) {
        ColumnVector c = child(v, s, name);
        return (c == null || c.isNullAt(rowId))
            ? Optional.empty()
            : Optional.of(c.getBoolean(rowId));
    }

    private static Map<String, String> map(ColumnVector v, StructType s, String name, int rowId) {
        ColumnVector c = child(v, s, name);
        if (c == null || c.isNullAt(rowId)) {
            return Collections.emptyMap();
        }
        MapValue mv = c.getMap(rowId);
        return mv == null ? Collections.emptyMap() : VectorUtils.toJavaMap(mv);
    }

    //////////////////////////////////
    // Member variables and methods //
    //////////////////////////////////

    private final long timestamp;
    private final Optional<String> engineInfo;
    private final Optional<String> operation;
    private final Map<String, String> operationParameters;
    private final Optional<Boolean> isBlindAppend;
    private final Optional<String> txnId;
    private Optional<Long> inCommitTimestamp;
    private final Map<String, String> operationMetrics;

    public CommitInfo(
            Optional<Long> inCommitTimestamp,
            long timestamp,
            Optional<String> engineInfo,
            Optional<String> operation,
            Map<String, String> operationParameters,
            Optional<Boolean> isBlindAppend,
            Optional<String> txnId,
            Map<String, String> operationMetrics) {
        this.inCommitTimestamp = requireNonNull(inCommitTimestamp);
        this.timestamp = timestamp;
        this.engineInfo = requireNonNull(engineInfo);
        this.operation = requireNonNull(operation);
        this.operationParameters = Collections.unmodifiableMap(requireNonNull(operationParameters));
        this.isBlindAppend = requireNonNull(isBlindAppend);
        this.txnId = requireNonNull(txnId);
        this.operationMetrics = Collections.unmodifiableMap(requireNonNull(operationMetrics));
    }

    public long getTimestamp() {
        return timestamp;
    }

    public Optional<String> getEngineInfo() {
        return engineInfo;
    }

    public Optional<String> getOperation() {
        return operation;
    }

    public Map<String, String> getOperationParameters() {
        return operationParameters;
    }

    public Optional<Boolean> getIsBlindAppend() {
        return isBlindAppend;
    }

    public Optional<String> getTxnId() {
        return txnId;
    }

    public Optional<Long> getInCommitTimestamp() {
        return inCommitTimestamp;
    }

    public Map<String, String> getOperationMetrics() {
        return operationMetrics;
    }

    public void setInCommitTimestamp(Optional<Long> inCommitTimestamp) {
        this.inCommitTimestamp = inCommitTimestamp;
    }

    /**
     * Encode as a {@link Row} object with the schema {@link CommitInfo#FULL_SCHEMA}.
     *
     * @return {@link Row} object with the schema {@link CommitInfo#FULL_SCHEMA}
     */
    public Row toRow() {
        Map<Integer, Object> commitInfo = new HashMap<>();
        commitInfo.put(
            COL_NAME_TO_ORDINAL.get("inCommitTimestamp"), inCommitTimestamp.orElse(null));
        commitInfo.put(COL_NAME_TO_ORDINAL.get("timestamp"), timestamp);
        commitInfo.put(COL_NAME_TO_ORDINAL.get("engineInfo"), engineInfo.orElse(null));
        commitInfo.put(COL_NAME_TO_ORDINAL.get("operation"), operation.orElse(null));
        commitInfo.put(
            COL_NAME_TO_ORDINAL.get("operationParameters"),
            stringStringMapValue(operationParameters));
        commitInfo.put(COL_NAME_TO_ORDINAL.get("isBlindAppend"), isBlindAppend.orElse(null));
        commitInfo.put(COL_NAME_TO_ORDINAL.get("txnId"), txnId.orElse(null));
        commitInfo.put(
            COL_NAME_TO_ORDINAL.get("operationMetrics"), stringStringMapValue(operationMetrics));

        return new GenericRow(CommitInfo.FULL_SCHEMA, commitInfo);
    }
}

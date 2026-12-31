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

import io.delta.kernel.CommitActions;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import java.util.List;
import java.util.Set;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.DeltaLogActionUtils}.
 *
 * <p>Callers use {@link DeltaAction} as a typed enum carrier (column name + schema) when iterating
 * commit-file actions, and call {@link #getActionsFromCommitFilesWithProtocolValidation}
 * on the streaming / CDC path. The {@link DeltaAction} enum is a real value type implemented
 * locally; the heavy static method is an assert-fail stub (commit-range / streaming is not
 * yet wired).
 */
public final class DeltaLogActionUtils {

    private DeltaLogActionUtils() {}

    /**
     * Wrapper for the {@code DeltaLogActionUtils.DeltaAction} enum. {@code colName} is the
     * Delta-log column name for that action; {@code schema} is the action's struct schema.
     *
     * <p>{@code colName} is populated locally (column names are protocol constants); {@code schema}
     * is not populated in the wrapper.
     */
    /**
     * Order and membership matches the kerneljvm
     * {@code kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction} enum
     * exactly so {@link io.delta.kernel.internal.jvm.spi.JvmHistorySpi}'s name-based translation
     * via {@code valueOf(name())} round-trips for every member. The drift is pinned by
     * {@code DeltaActionEnumDriftTest} -- if either side gains a constant the other
     * doesn't, the test fails at build time.
     *
     * <p>Note: the shaded kernel's {@code DeltaLogActionUtils.DeltaAction} enum currently
     * does NOT have {@code DOMAINMETADATA}. The FFI {@link io.delta.kernel.spi.HistorySpi} default
     * throws on {@code getActionsFromCommitFilesWithProtocolValidation} regardless of the
     * action set, so passing {@code DOMAINMETADATA} from a wrapper caller against the FFI
     * backend would surface a Phase-3 stub error rather than a wrong-action NPE.
     */
    public enum DeltaAction {
        REMOVE("remove", null),
        ADD("add", null),
        METADATA("metaData", null),
        PROTOCOL("protocol", null),
        COMMITINFO("commitInfo", null),
        CDC("cdc", null),
        TXN("txn", null),
        DOMAINMETADATA("domainMetadata", null);

        public final String colName;
        public final StructType schema;

        DeltaAction(String colName, StructType schema) {
            this.colName = colName;
            this.schema = schema;
        }
    }

    public static CloseableIterator<CommitActions> getActionsFromCommitFilesWithProtocolValidation(
            Engine engine, String tablePath, List<?> commitFiles, Set<DeltaAction> actionSet) {
        return io.delta.kernel.spi.HistorySpiHolder.INSTANCE
            .getActionsFromCommitFilesWithProtocolValidation(
                engine, tablePath, commitFiles, actionSet);
    }
}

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

import io.delta.kernel.internal.DeltaLogActionUtils;

import java.util.EnumSet;
import java.util.Set;

/** Maps Java Kernel Delta-log actions to Unified Kernel actions. */
public final class JnrDeltaActionMapping {

    private JnrDeltaActionMapping() {}

    public static Set<io.delta.unified_kernel.CommitRange.DeltaAction> toKernelActions(
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        if (actionSet == null || actionSet.isEmpty()) {
            throw new IllegalArgumentException("Commit-range actionSet must be non-empty");
        }
        EnumSet<io.delta.unified_kernel.CommitRange.DeltaAction> actions = EnumSet.noneOf(
            io.delta.unified_kernel.CommitRange.DeltaAction.class);
        for (DeltaLogActionUtils.DeltaAction action : actionSet) {
            actions.add(toKernelAction(action));
        }
        return actions;
    }

    private static io.delta.unified_kernel.CommitRange.DeltaAction toKernelAction(
            DeltaLogActionUtils.DeltaAction action) {
        return switch (action) {
            case ADD -> io.delta.unified_kernel.CommitRange.DeltaAction.ADD;
            case REMOVE -> io.delta.unified_kernel.CommitRange.DeltaAction.REMOVE;
            case METADATA -> io.delta.unified_kernel.CommitRange.DeltaAction.METADATA;
            case PROTOCOL -> io.delta.unified_kernel.CommitRange.DeltaAction.PROTOCOL;
            case COMMITINFO -> io.delta.unified_kernel.CommitRange.DeltaAction.COMMIT_INFO;
            case CDC -> io.delta.unified_kernel.CommitRange.DeltaAction.CDC;
            case DOMAINMETADATA -> io.delta.unified_kernel.CommitRange.DeltaAction.DOMAIN_METADATA;
            case TXN -> io.delta.unified_kernel.CommitRange.DeltaAction.SET_TRANSACTION;
            default -> throw new IllegalArgumentException(
                "DeltaAction '" + action + "' has no Unified Kernel action mapping");
        };
    }
}

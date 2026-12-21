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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import io.delta.kernel.util.BackendParameterized;

/**
 * Pin the wrapper {@link DeltaLogActionUtils.DeltaAction} enum to its kerneljvm
 * counterpart by name. {@code JvmHistorySpi.getActionsFromCommitFilesWithProtocolValidation}
 * translates wrapper -> kerneljvm via {@code DeltaAction.valueOf(name())}; if the wrapper
 * gains a constant the kerneljvm enum doesn't have, that translation throws at runtime
 * with a message that leaks the shaded namespace. This test fails at build time instead.
 */
@BackendParameterized
public class DeltaActionEnumDriftTest {

    @Test
    void everyWrapperConstantIsResolvableInKerneljvm() {
        for (DeltaLogActionUtils.DeltaAction wrapper : DeltaLogActionUtils.DeltaAction.values()) {
            kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction shaded =
                kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction.valueOf(
                    wrapper.name());
            assertNotNull(shaded);
            assertEquals(wrapper.name(), shaded.name());
        }
    }

    @Test
    void cardinalityMatchesKerneljvm() {
        // Equal cardinality is the strongest possible drift guard: it catches both
        // additions on either side. If kerneljvm gains a constant, JvmHistorySpi callers
        // that build EnumSets from the wrapper enum will silently miss the new action;
        // if the wrapper gains one, the valueOf() translation in JvmHistorySpi throws at
        // runtime. Either direction is a regression.
        assertEquals(
            kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction.values().length,
            DeltaLogActionUtils.DeltaAction.values().length,
            "wrapper DeltaAction enum must mirror kerneljvm DeltaAction cardinality;"
                + " update DeltaLogActionUtils.DeltaAction whenever the kernel adds a new"
                + " action (or vice versa)");
    }
}

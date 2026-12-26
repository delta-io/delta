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

package io.delta.kernel;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class OperationTest {

    @Test
    void allEnumValuesHaveMatchingDescriptionsAsShaded() {
        for (Operation wrapper : Operation.values()) {
            kerneljvm.io.delta.kernel.Operation shadedOp =
                    kerneljvm.io.delta.kernel.Operation.valueOf(wrapper.name());
            assertEquals(shadedOp.getDescription(), wrapper.getDescription());
        }
    }

    @Test
    void unwrapProducesShadedWithSameName() {
        for (Operation wrapper : Operation.values()) {
            kerneljvm.io.delta.kernel.Operation shadedOp = wrapper.unwrap();
            assertEquals(wrapper.name(), shadedOp.name());
        }
    }

    @Test
    void wrapInvertsUnwrap() {
        for (Operation wrapper : Operation.values()) {
            assertEquals(wrapper, Operation.wrap(wrapper.unwrap()));
        }
    }

    @Test
    void wrapAcceptsNull() {
        assertNull(Operation.wrap(null));
    }

    @Test
    void coverageMatchesShadedEnumCardinality() {
        assertEquals(
                kerneljvm.io.delta.kernel.Operation.values().length,
                Operation.values().length,
                "wrapper Operation enum must mirror shaded Operation cardinality; if the kernel"
                        + " adds a new operation, the wrapper must be updated");
    }
}

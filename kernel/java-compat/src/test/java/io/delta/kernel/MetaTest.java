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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class MetaTest {

    @Test
    void kernelVersionForwardsToShaded() {
        assertNotNull(Meta.KERNEL_VERSION);
        assertEquals(kerneljvm.io.delta.kernel.Meta.KERNEL_VERSION, Meta.KERNEL_VERSION);
        assertFalse(Meta.KERNEL_VERSION.isEmpty());
    }
}

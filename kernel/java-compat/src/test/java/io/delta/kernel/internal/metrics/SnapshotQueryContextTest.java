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

package io.delta.kernel.internal.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class SnapshotQueryContextTest {

    @Test
    void forVersionSnapshotProducesDelegateWithMatchingState() {
        SnapshotQueryContext ctx = SnapshotQueryContext.forVersionSnapshot("/tmp/tbl", 42L);
        assertNotNull(ctx);
        assertNotNull(ctx.unwrap());
        assertEquals("/tmp/tbl", ctx.unwrap().getTablePath());
        assertTrue(ctx.unwrap().getResolvedVersion().isPresent());
        assertEquals(42L, ctx.unwrap().getResolvedVersion().get().longValue());
    }

    @Test
    void wrapNullReturnsNull() {
        assertNull(SnapshotQueryContext.wrap(null));
    }

    @Test
    void wrapPreservesIdentityOfDelegate() {
        kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext shaded =
                kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext.forVersionSnapshot(
                        "/tmp/tbl", 7L);
        SnapshotQueryContext wrapped = SnapshotQueryContext.wrap(shaded);
        assertSame(shaded, wrapped.unwrap());
    }
}

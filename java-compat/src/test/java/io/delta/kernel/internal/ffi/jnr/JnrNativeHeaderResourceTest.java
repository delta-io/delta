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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class JnrNativeHeaderResourceTest {

    @Test
    void jarContainsKernelCHeader() throws IOException {
        try (InputStream stream = getClass().getResourceAsStream(
                "/native/include/delta_kernel_ffi.h")) {
            assertNotNull(stream, "delta_kernel_ffi.h must be packaged in the main jar");
            String header = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(header.contains("typedef struct KernelStringSlice"));
            assertTrue(header.contains("typedef struct ExternResulti64"));
        }
    }
}

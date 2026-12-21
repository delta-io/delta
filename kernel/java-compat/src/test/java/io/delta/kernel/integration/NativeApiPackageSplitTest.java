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

package io.delta.kernel.integration;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.kernel.util.BackendParameterized;

import org.junit.jupiter.api.Test;

/** Verifies the package layout exposed by the shipped jar. */
@BackendParameterized
class NativeApiPackageSplitTest {

    @Test
    void nativeApiAndVisitorPackagesAreOnClasspath() throws Exception {
        Class.forName("io.delta.kernel.nativeapi.Scan");
        Class.forName("io.delta.kernel.nativeapi.ScanBuilder");
        Class.forName("io.delta.kernel.visitor.schema.SchemaConstructor");
        Class.forName("io.delta.kernel.visitor.expressions.ExpressionVisitor");
    }

    @Test
    void oldApiPackageIsAbsentFromClasspath() {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("delta.io.api.Scan"));
        assertThrows(
            ClassNotFoundException.class,
            () -> Class.forName("delta.io.api.schema.DataType"));
    }

    @Test
    void unifiedKernelUsesRenamedPackage() throws ClassNotFoundException {
        Class.forName("io.delta.unified_kernel.Snapshot");
        assertThrows(
            ClassNotFoundException.class,
            () -> Class.forName("io.delta.unified.Snapshot"));
    }

    @Test
    void nativeScanTypesSatisfyKernelWrapperInterfaces() {
        assertTrue(io.delta.kernel.Scan.class.isAssignableFrom(Scan.class));
        assertTrue(io.delta.kernel.ScanBuilder.class.isAssignableFrom(ScanBuilder.class));
    }
}

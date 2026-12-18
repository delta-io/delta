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

import io.delta.kernel.internal.jvm.JvmCommitterFactory;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.expressions.AlwaysFalse;
import io.delta.kernel.expressions.AlwaysTrue;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.metrics.FileSizeHistogramResult;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.CollationIdentifier;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNull;
import io.delta.kernel.util.BackendParameterized;

/**
 * Cross-cutting test that pins the {@code wrap(null) -> null} convention for every wrapper
 * factory. This invariant is load-bearing for FFI glue paths that propagate kernel
 * {@code null} returns through the wrapper layer (e.g. {@code Snapshot.getDomainMetadata()},
 * {@code FieldMetadata.getMetadata("missing")}, schema visitor callbacks for missing fields,
 * etc.).
 *
 * <p>A regression here would surface as a {@link NullPointerException} in production code
 * that previously worked. Pin one assertion per wrapper to catch it at unit-test time.
 */
@BackendParameterized
public class WrapNullSafetyTest {

    @Test
    void typesFromJavaKernelTypeNullReturnsNull() {
        assertNull(StringType.fromJavaKernelType(null));
        assertNull(DecimalType.fromJavaKernelType(null));
        assertNull(ArrayType.fromJavaKernelType(null));
        assertNull(MapType.fromJavaKernelType(null));
        assertNull(StructType.fromJavaKernelType(null));
        assertNull(StructField.fromJavaKernelType(null));
        assertNull(FieldMetadata.fromJavaKernelType(null));
        assertNull(CollationIdentifier.fromJavaKernelType(null));
    }

    @Test
    void actionsWrapperNullReturnsNull() {
        assertNull(Protocol.fromJavaKernel(null));
        assertNull(Metadata.fromJavaKernel(null));
        assertNull(Format.fromJavaKernel(null));
        assertNull(DomainMetadata.fromJavaKernel(null));
    }

    @Test
    void statsWrapperNullReturnsNull() {
        assertNull(FileSizeHistogramResult.fromJavaKernel(null));
    }

    @Test
    void commitWrapperNullReturnsNull() {
        assertNull(JvmCommitterFactory.wrap(null));
    }

    @Test
    void expressionsWrapperNullReturnsNull() {
        // Expression conversion is centralized in the bridge; both directions must map null to
        // null so FFI glue paths can propagate kernel null returns through the wrapper layer.
        assertNull(DropinExpressionWrappers.wrap(null));
        assertNull(DropinExpressionWrappers.toJavaKernel(null));
        // AlwaysTrue/AlwaysFalse are pure singletons accessed via the ALWAYS_TRUE / ALWAYS_FALSE
        // constants.
        org.junit.jupiter.api.Assertions.assertNotNull(AlwaysTrue.ALWAYS_TRUE);
        org.junit.jupiter.api.Assertions.assertNotNull(AlwaysFalse.ALWAYS_FALSE);
    }

    @Test
    void closeableIteratorAdapterNullReturnsNull() {
        assertNull(CloseableIteratorAdapter.wrap(null));
        assertNull(CloseableIteratorAdapter.unwrap(null));
    }
}

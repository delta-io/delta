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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.engine.Engine;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * {@link JvmEngineDelegateAccess#require(Engine)} is the cross-backend safety net: every
 * JVM-backend SPI call funnels through it so a caller that accidentally passes an
 * FFI-constructed engine gets an actionable {@link IllegalArgumentException} rather than
 * a silent {@code ClassCastException} deep inside kerneljvm code.
 *
 * <p>Without these tests, narrowing the {@code instanceof} check or swapping the message
 * for a generic one would pass every other test in the suite -- this is exactly the kind
 * of guard that rots silently during refactors.
 */
@BackendParameterized
class JvmEngineDelegateAccessTest {

    @Test
    void require_returnsDelegateForJvmBackedEngine() {
        kerneljvm.io.delta.kernel.engine.Engine kjvm = newFakeKjvmEngine();
        Engine wrapper = new JvmBackedEngine(kjvm);

        kerneljvm.io.delta.kernel.engine.Engine got = JvmEngineDelegateAccess.require(wrapper);

        assertSame(kjvm, got, "JVM-backed engine must return its stored kerneljvm delegate.");
    }

    @Test
    void require_rejectsNonJvmEngineWithActionableMessage() {
        Engine ffiLike = new NonJvmEngine(); // does not implement JvmEngineDelegateAccess

        IllegalArgumentException ex = assertThrows(
            IllegalArgumentException.class,
            () -> JvmEngineDelegateAccess.require(ffiLike));

        String msg = ex.getMessage();
        assertTrue(msg.contains("JVM kernel backend requires a JVM-backed Engine"),
            "Message must state the backend precondition. Got: " + msg);
        assertTrue(msg.contains(ffiLike.getClass().getName()),
            "Message must name the offending class so operators can trace the mix. Got: "
                + msg);
        assertTrue(msg.contains("delta.kernel.engine=jvm"),
            "Message must hint at the system property for selecting the matching backend. "
                + "Got: " + msg);
    }

    @Test
    void require_rejectsNullEngineWithExplicitNullMarker() {
        IllegalArgumentException ex = assertThrows(
            IllegalArgumentException.class,
            () -> JvmEngineDelegateAccess.require(null));

        assertTrue(ex.getMessage().contains("Got: null"),
            "Null input must surface as an explicit 'Got: null' rather than a generic "
                + "NullPointerException. Got: " + ex.getMessage());
    }

    @Test
    void require_delegateIsExactlyWhatKerneljvmDelegateReturns() {
        // If someone introduces an indirection (e.g. a wrap-on-every-call) inside require,
        // this test catches the identity drift.
        kerneljvm.io.delta.kernel.engine.Engine kjvm = newFakeKjvmEngine();
        JvmBackedEngine wrapper = new JvmBackedEngine(kjvm);

        assertSame(wrapper.kerneljvmDelegate(), JvmEngineDelegateAccess.require(wrapper));
        assertEquals(0, wrapper.closeCount,
            "require must not close or mutate the wrapper.");
    }

    // === Test helpers ===========================================================

    private static kerneljvm.io.delta.kernel.engine.Engine newFakeKjvmEngine() {
        return new kerneljvm.io.delta.kernel.engine.Engine() {
            @Override public kerneljvm.io.delta.kernel.engine.ExpressionHandler
                    getExpressionHandler() {
                throw new UnsupportedOperationException("test stub");
            }
            @Override public kerneljvm.io.delta.kernel.engine.JsonHandler getJsonHandler() {
                throw new UnsupportedOperationException("test stub");
            }
            @Override public kerneljvm.io.delta.kernel.engine.FileSystemClient
                    getFileSystemClient() {
                throw new UnsupportedOperationException("test stub");
            }
            @Override public kerneljvm.io.delta.kernel.engine.ParquetHandler
                    getParquetHandler() {
                throw new UnsupportedOperationException("test stub");
            }
        };
    }

    /** Wrapper engine that implements the JVM-backend side-channel. */
    private static final class JvmBackedEngine implements Engine, JvmEngineDelegateAccess {
        private final kerneljvm.io.delta.kernel.engine.Engine delegate;
        int closeCount = 0;

        JvmBackedEngine(kerneljvm.io.delta.kernel.engine.Engine delegate) {
            this.delegate = delegate;
        }

        @Override public kerneljvm.io.delta.kernel.engine.Engine kerneljvmDelegate() {
            return delegate;
        }

        @Override public void close() {
            closeCount++;
        }
    }

    /** Plain wrapper engine that does NOT implement the JVM-backend side-channel. */
    private static final class NonJvmEngine implements Engine {
        @Override public void close() {}
    }
}

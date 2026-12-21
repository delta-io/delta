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

import io.delta.unified_kernel.internal.ffi.UpcallGuard;

import jnr.ffi.Pointer;

import io.delta.unified_kernel.internal.ffi.bindings.SchemaPushVisitorFn;
import io.delta.kernel.visitor.schema.SchemaVisitor;

/**
 * Bridges the kernel's {@code engine_schema_visitor_fn} upcall to a typed
 * engine-side {@link SchemaVisitor}. When the kernel calls back during
 * {@code scan_builder_with_schema} / {@code new_create_table_txn_builder}, this
 * class wraps the kernel-supplied state pointer in a
 * {@link JnrSchemaItemVisitor} and delegates to the engine's typed walk.
 *
 * <p>The {@code engineData} pointer is unused; the captured schema lives on
 * this Java instance through the closure.
 *
 * <p>An exception out of {@link #call} would crash the JVM through the libffi
 * frame, so {@link UpcallGuard} catches and stashes it; {@link #call} then
 * returns the sentinel {@code -1} so the kernel sees the failure as a bad id
 * and bails out cleanly. The caller drains the guard after the kernel returns
 * and rethrows the captured Java exception.
 */
public final class JnrSchemaVisitorReceiver<S> implements SchemaPushVisitorFn {

    private final S schema;
    private final SchemaVisitor<S> visitor;
    private final UpcallGuard guard;

    public JnrSchemaVisitorReceiver(S schema, SchemaVisitor<S> visitor, UpcallGuard guard) {
        this.schema = schema;
        this.visitor = visitor;
        this.guard = guard;
    }

    @Override
    public long call(Pointer engineData, Pointer state) {
        return guard.runWith(
            () -> visitor.visit(schema, new JnrSchemaItemVisitor(state, guard)),
            -1L);
    }
}

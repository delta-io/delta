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

/**
 * Engine-facing API for opaque-predicate evaluation against the Rust kernel.
 *
 * <p>{@link io.delta.kernel.pruning.OpaqueEvalContext} registers handlers for
 * engine-defined predicate operators ({@code LIKE}, {@code STARTS_WITH},
 * composite engine ops, ...). Kernel dispatches both row-time and
 * stats-time evaluation back through the registered
 * {@link io.delta.kernel.pruning.OpaqueEvalHandler}, handing the engine
 * pre-evaluated args as an Arrow {@code VectorSchemaRoot}.
 *
 * <p><b>Backend support:</b> the Rust kernel (JNR). The JVM backend has no
 * kernel FFI, so {@code OpaqueEvalContext.builder().build()} throws
 * on JVM.
 */
package io.delta.kernel.pruning;

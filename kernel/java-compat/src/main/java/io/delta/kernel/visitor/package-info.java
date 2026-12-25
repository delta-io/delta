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
 * Engine-agnostic visitor contracts for encoding schemas and predicates
 * across the Rust FFI boundary. Callers implement the visitor interfaces
 * under {@link io.delta.kernel.visitor.schema} and {@link io.delta.kernel.visitor.expressions}
 * to feed engine-typed payloads into the kernel without those types crossing
 * the C ABI.
 *
 * <p>{@code KernelSchemaVisitor} / {@code KernelSchemaConstructor} /
 * {@code KernelExpressionVisitor} are pre-built implementations that walk
 * {@link io.delta.kernel.types.StructType} / {@link io.delta.kernel.expressions.Predicate}
 * trees against the kernel's {@code visit_schema} / {@code visit_expression}
 * callbacks.
 *
 * <p>These types are native-only -- not part of the drop-in
 * {@code io.delta.kernel.*} surface -- and back the JNR FFI visitor protocol.
 */
package io.delta.kernel.visitor;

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

package io.delta.kernel.visitor.schema;

import java.util.List;
import java.util.Map;

/**
 * Build a schema of type S. For a struct, field specifications are of type F.
 *
 * <p>The {@code metadata} parameter on each {@code construct*} method carries the
 * Delta field metadata associated with the field, as a kernel-agnostic
 * {@code Map<String, Object>} (keys are always strings; values are untyped
 * {@link Object}). The map may be {@code null} or empty when the field carries no
 * metadata; implementations should treat both cases as "no metadata".
 *
 * <p><b>Value typing.</b> The schema visitor path types each value from the kernel's
 * {@code CMetadataValueKind} tag: numbers arrive as {@link Long},
 * booleans as {@link Boolean}, strings as {@link String}, and JSON as nested
 * {@link Map}/{@link List} structures or boxed JSON scalars ({@link Long},
 * {@link Double}, {@link Boolean}, {@link String}, or null). Direct in-JVM callers
 * (e.g. tests) may supply any of these runtime types; implementations should dispatch
 * on the runtime type rather than assume one.
 */
public interface SchemaConstructor<S, F> {
  F constructField(String name, DataType dataType, boolean isNullable,
                   Map<String, Object> metadata);
  F constructDecimal(String name, short precision, short scale, boolean isNullable,
                     Map<String, Object> metadata);
  F constructStruct(String name, List<F> fields, boolean isNullable,
                    Map<String, Object> metadata);
  F constructArray(String name, F elementTypeField, boolean isNullable,
                   Map<String, Object> metadata);
  F constructMap(String name, F keyTypeField, F valueField, boolean isNullable,
                 Map<String, Object> metadata);
  F constructGeometry(String name, String crs, boolean isNullable, Map<String, Object> metadata);
  F constructGeography(String name, String crs, String algorithm, boolean isNullable,
                       Map<String, Object> metadata);
  S constructSchema(List<F> fields);
}

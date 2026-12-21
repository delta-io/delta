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

package io.delta.kernel.internal.util;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Schema-related helpers.
 *
 * <p>Standalone port of the Java kernel's {@code io.delta.kernel.internal.util.SchemaUtils},
 * covering the column-path helpers used by the schema-iteration / JSON-serde path.
 */
public class SchemaUtils {

    private SchemaUtils() {}

    /** @return column name by concatenating the column path elements (think of nested) with dots */
    public static String concatWithDot(List<String> columnPath) {
        return columnPath.stream().map(SchemaUtils::escapeDots).collect(Collectors.joining("."));
    }

    private static String escapeDots(String name) {
        return name.contains(".") ? "`" + name + "`" : name;
    }
}

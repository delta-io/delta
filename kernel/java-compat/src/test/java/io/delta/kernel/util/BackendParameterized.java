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

package io.delta.kernel.util;

import org.junit.jupiter.api.Tag;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a test that exercises only the backend-agnostic API
 * ({@code io.delta.kernel.*} or {@code io.delta.kernel.nativeapi.*}) and runs unchanged on
 * every backend. Pass {@code -Ddelta.kernel.engine=jnr} or {@code -Ddelta.kernel.engine=jvm}
 * to select the backend.
 *
 * <p>If a test imports a JNR-internal type, tag it {@link JnrOnly} instead.
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Tag("backend-parameterized")
public @interface BackendParameterized {
}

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

package io.delta.kernel.internal.actions;

import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import java.io.Serializable;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Storage format of a Delta table (provider and options).
 */
public final class Format implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final StructType FULL_SCHEMA =
        new StructType()
            .add("provider", StringType.STRING, false /* nullable */)
            .add(
                "options",
                new MapType(StringType.STRING, StringType.STRING, false),
                true /* nullable */);

    private final String provider;
    private final Map<String, String> options;

    public Format() {
        this("parquet", Collections.emptyMap());
    }

    public Format(String provider, Map<String, String> options) {
        this.provider = provider;
        this.options = options == null ? Collections.emptyMap() : options;
    }

    public static Format fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.Format javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new Format(javaKernel.getProvider(), javaKernel.getOptions());
    }

    public kerneljvm.io.delta.kernel.internal.actions.Format toJavaKernel() {
        return new kerneljvm.io.delta.kernel.internal.actions.Format(provider, options);
    }

    public String getProvider() {
        return provider;
    }

    public Map<String, String> getOptions() {
        return Collections.unmodifiableMap(options);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Format)) {
            return false;
        }
        Format other = (Format) o;
        return Objects.equals(provider, other.provider)
            && Objects.equals(options, other.options);
    }

    @Override
    public int hashCode() {
        return Objects.hash(provider, options);
    }

    @Override
    public String toString() {
        return "Format{provider='" + provider + "', options=" + options + '}';
    }
}

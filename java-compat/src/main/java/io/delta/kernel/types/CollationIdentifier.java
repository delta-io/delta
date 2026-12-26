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

package io.delta.kernel.types;

import static io.delta.kernel.internal.util.Preconditions.checkArgument;

import java.util.Objects;
import java.util.Optional;

/**
 * Identifies the collation for a {@link StringType}.
 *
 * <p>See <a href="https://github.com/delta-io/delta/blob/master/protocol_rfcs/collated-string-type.md">
 * the collated string type RFC</a> for the identifier format.
 */
public final class CollationIdentifier {

    /** The default Spark UTF8_BINARY collation. */
    public static final CollationIdentifier SPARK_UTF8_BINARY =
            new CollationIdentifier("SPARK", "UTF8_BINARY");

    private final String provider;
    private final String name;
    private final Optional<String> version;

    private CollationIdentifier(String provider, String collationName) {
        this(provider, collationName, Optional.<String>empty());
    }

    private CollationIdentifier(
            String provider, String collationName, Optional<String> version) {
        Objects.requireNonNull(provider, "Collation provider cannot be null.");
        Objects.requireNonNull(collationName, "Collation name cannot be null.");
        Objects.requireNonNull(version, "Collation version cannot be null.");

        this.provider = provider.toUpperCase();
        this.name = collationName.toUpperCase();
        this.version = version.map(String::toUpperCase);
    }

    public static CollationIdentifier fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.CollationIdentifier javaKernelCollation) {
        return javaKernelCollation == null
                ? null
                : new CollationIdentifier(
                        javaKernelCollation.getProvider(),
                        javaKernelCollation.getName(),
                        javaKernelCollation.getVersion());
    }

    public kerneljvm.io.delta.kernel.types.CollationIdentifier toJavaKernelType() {
        return kerneljvm.io.delta.kernel.types.CollationIdentifier.fromString(toString());
    }

    /**
     * Parse a collation identifier from its string form
     * {@code PROVIDER.COLLATION_NAME[.COLLATION_VERSION]}.
     */
    public static CollationIdentifier fromString(String identifier) {
        long numDots = identifier.chars().filter(ch -> ch == '.').count();
        checkArgument(numDots > 0, "Invalid collation identifier: %s", identifier);
        if (numDots == 1) {
            String[] parts = identifier.split("\\.");
            return new CollationIdentifier(parts[0], parts[1]);
        } else {
            String[] parts = identifier.split("\\.", 3);
            return new CollationIdentifier(parts[0], parts[1], Optional.of(parts[2]));
        }
    }

    /** @return collation provider. */
    public String getProvider() {
        return provider;
    }

    /** @return collation name. */
    public String getName() {
        return name;
    }

    /** @return collation version. */
    public Optional<String> getVersion() {
        return version;
    }

    /** @return whether this is the default Spark UTF8_BINARY collation. */
    public boolean isSparkUTF8BinaryCollation() {
        return equals(SPARK_UTF8_BINARY);
    }

    /** @return collation identifier in the form {@code PROVIDER.COLLATION_NAME}. */
    public String toStringWithoutVersion() {
        return String.format("%s.%s", provider, name);
    }

    /** Collation identifiers are identical when the provider, name, and version are the same. */
    @Override
    public boolean equals(Object o) {
        if (!(o instanceof CollationIdentifier)) {
            return false;
        }
        CollationIdentifier other = (CollationIdentifier) o;
        return this.provider.equals(other.provider)
                && this.name.equals(other.name)
                && this.version.equals(other.version);
    }

    @Override
    public int hashCode() {
        return Objects.hash(provider, name, version);
    }

    @Override
    public String toString() {
        if (version.isPresent()) {
            return String.format("%s.%s.%s", provider, name, version.get());
        } else {
            return String.format("%s.%s", provider, name);
        }
    }
}

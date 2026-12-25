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

/** The data type representing {@code string} type values. */
public final class StringType extends BasePrimitiveType {

    public static final StringType STRING = new StringType(CollationIdentifier.SPARK_UTF8_BINARY);

    private final CollationIdentifier collationIdentifier;

    /**
     * @param collationIdentifier the collation used for string comparison and sorting, which
     *     determines how strings are ordered and compared in query operations.
     */
    public StringType(CollationIdentifier collationIdentifier) {
        super("string");
        this.collationIdentifier = collationIdentifier;
    }

    /**
     * @param collationName name of the collation in which this StringType is observed, in the
     *     form {@code PROVIDER.COLLATION_NAME[.VERSION]}.
     */
    public StringType(String collationName) {
        super("string");
        this.collationIdentifier = CollationIdentifier.fromString(collationName);
    }

    public static StringType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.StringType javaKernelType) {
        if (javaKernelType == null) {
            return null;
        }
        CollationIdentifier collation =
                CollationIdentifier.fromJavaKernelType(javaKernelType.getCollationIdentifier());
        // Reuse the singleton for the (overwhelmingly common) uncollated case.
        return collation.isSparkUTF8BinaryCollation() ? STRING : new StringType(collation);
    }

    @Override
    public kerneljvm.io.delta.kernel.types.StringType toJavaKernelType() {
        // The Java kernel singleton already carries the default collation, so reuse it rather than
        // allocating an equal instance for the (overwhelmingly common) uncollated case.
        if (isUTF8BinaryCollated()) {
            return kerneljvm.io.delta.kernel.types.StringType.STRING;
        }
        return new kerneljvm.io.delta.kernel.types.StringType(
                collationIdentifier.toJavaKernelType());
    }

    /** @return this string type's collation identifier */
    public CollationIdentifier getCollationIdentifier() {
        return collationIdentifier;
    }

    /** @return true if this StringType uses the default Spark UTF8_BINARY collation. */
    public boolean isUTF8BinaryCollated() {
        return collationIdentifier.isSparkUTF8BinaryCollation();
    }

    /** Any two string types are equivalent; collation is ignored. */
    @Override
    public boolean equivalent(DataType dataType) {
        return dataType instanceof StringType;
    }

    /** Any string type is write-compatible with any other; collation is ignored. */
    @Override
    public boolean isWriteCompatible(DataType dataType) {
        return dataType instanceof StringType;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof StringType)) {
            return false;
        }
        StringType that = (StringType) o;
        return collationIdentifier.equals(that.collationIdentifier);
    }

    /**
     * Overridden because {@code toString()} may be used for schema serialization and similar
     * contexts, so collation information must be included.
     */
    @Override
    public String toString() {
        if (isUTF8BinaryCollated()) {
            return super.toString();
        } else {
            return String.format("string collate %s", collationIdentifier.getName());
        }
    }
}

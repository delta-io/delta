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

package io.delta.kernel.nativeapi;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/**
 * Represents a single file to be scanned, as returned by {@link Scan#getScanFileIter}.
 * <p>
 * The {@code selectionVector} indicates which rows are live:
 * an empty array means no deletion vector (read all rows);
 * a non-empty array is a per-row boolean mask ({@code true} = row is live).
 */
public class ScanFileRow {
    private final String path;
    private final long size;
    private final long modificationTime;
    private final boolean[] selectionVector;
    private final Map<String, String> partitionValues;

    public ScanFileRow(String path, long size, long modificationTime, Map<String, String> partitionValues, boolean[] selectionVector) {
        this.path = path;
        this.size = size;
        this.modificationTime = modificationTime;
        this.partitionValues = Collections.unmodifiableMap(partitionValues);
        this.selectionVector = Arrays.copyOf(selectionVector, selectionVector.length);
    }

    public String getPath() { return path; }
    public long getSize() { return size; }
    public long getModificationTime() { return modificationTime; }
    public Map<String, String> getPartitionValues() { return partitionValues; }
    public boolean[] getSelectionVector() { return Arrays.copyOf(selectionVector, selectionVector.length); }
}

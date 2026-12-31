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

package io.delta.kernel.transaction;

import io.delta.kernel.expressions.Column;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DataLayoutSpecTest {

    @Test
    void noDataLayoutHasNeitherPartitioningNorClustering() {
        DataLayoutSpec spec = DataLayoutSpec.noDataLayout();
        assertFalse(spec.hasPartitioning());
        assertFalse(spec.hasClustering());
        assertTrue(spec.hasNoDataLayoutSpec());
    }

    @Test
    void partitionedReturnsWrapperColumns() {
        List<Column> cols = Arrays.asList(new Column("a"), new Column("b"));
        DataLayoutSpec spec = DataLayoutSpec.partitioned(cols);
        assertTrue(spec.hasPartitioning());
        assertFalse(spec.hasClustering());
        List<Column> partitionCols = spec.getPartitionColumns();
        assertEquals(2, partitionCols.size());
        assertTrue(partitionCols.get(0) instanceof Column);
        assertEquals(Arrays.asList("a", "b"), spec.getPartitionColumnsAsStrings());
    }

    @Test
    void clusteredReturnsWrapperColumns() {
        DataLayoutSpec spec = DataLayoutSpec.clustered(Arrays.asList(new Column("a")));
        assertTrue(spec.hasClustering());
        assertFalse(spec.hasPartitioning());
        List<Column> clusterCols = spec.getClusteringColumns();
        assertEquals(1, clusterCols.size());
    }

    @Test
    void gettingPartitionColumnsWithoutPartitioningThrows() {
        DataLayoutSpec spec = DataLayoutSpec.noDataLayout();
        assertThrows(IllegalStateException.class, spec::getPartitionColumns);
    }

    @Test
    void toJavaKernelReflectsLayout() {
        // The standalone DataLayoutSpec owns its fields; toJavaKernel() reconstructs the shaded
        // spec for the JVM backend. Verify the layout flavor is preserved across the boundary.
        assertTrue(DataLayoutSpec.noDataLayout().toJavaKernel().hasNoDataLayoutSpec());
        assertTrue(
            DataLayoutSpec.partitioned(Arrays.asList(new Column("a")))
                .toJavaKernel()
                .hasPartitioning());
        assertTrue(
            DataLayoutSpec.clustered(Arrays.asList(new Column("a")))
                .toJavaKernel()
                .hasClustering());
    }
}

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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.internal.jvm.spi.JvmTableManagerSpi;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.TestResourceUtil;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Verifies transaction-id forwarding and the JVM backend's explicit data-change limitation.
 * Exercises the public overload with JVM snapshots and adapter forwarding with a recording
 * delegate.
 */
@BackendParameterized
class JvmUpdateTableTransactionBuilderTest {

    @Test
    void snapshotDataChangeOverloadAcceptsTrueAndCommitsOnJvm(@TempDir Path tempDir)
            throws IOException {
        String tablePath = FixtureSeeder.copyDirectory(
                TestResourceUtil.getResourcePath(
                        getClass(), "/basic_partitioned/delta"), tempDir.resolve("table"));
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(tablePath);
                Snapshot snapshot = new JvmTableManagerSpi().loadSnapshot(engine, tablePath);
                var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE, true);
                Transaction transaction = builder.build(engine)) {
            assertEquals(snapshot.getVersion() + 1, transaction.commit(engine));
        }
    }

    @Test
    void snapshotDataChangeOverloadRejectsFalseOnJvm(@TempDir Path tempDir) throws IOException {
        String tablePath = FixtureSeeder.copyDirectory(
                TestResourceUtil.getResourcePath(
                        getClass(), "/basic_partitioned/delta"), tempDir.resolve("table"));
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(tablePath);
                Snapshot snapshot = new JvmTableManagerSpi().loadSnapshot(engine, tablePath)) {
            assertThrows(UnsupportedOperationException.class,
                    () -> snapshot.buildUpdateTableTransaction("test", Operation.WRITE, false));
        }
    }

    @Test
    void withDataChangeTrueAcceptsDefaultIntent() {
        var wrapper = new JvmUpdateTableTransactionBuilder(new RecordingDelegate());
        assertSame(wrapper, wrapper.withDataChange(true));
    }

    @Test
    void withDataChangeFalseRejectsUnsupportedIntentWithoutChangingBuilder() {
        var wrapper = new JvmUpdateTableTransactionBuilder(new RecordingDelegate());
        var failure = assertThrows(UnsupportedOperationException.class,
                () -> wrapper.withDataChange(false));
        assertTrue(failure.getMessage().contains("withDataChange(false)"));
        assertSame(wrapper, wrapper.withDataChange(true));
    }

    @Test
    void withTransactionId_forwardsArgsToDelegateAndWrapsResult() {
        RecordingDelegate delegate = new RecordingDelegate();
        JvmUpdateTableTransactionBuilder wrapper = new JvmUpdateTableTransactionBuilder(delegate);

        UpdateTableTransactionBuilder result = wrapper.withTransactionId("app-id", 7L);

        assertEquals("app-id", delegate.lastApplicationId,
            "applicationId must be forwarded verbatim to the kerneljvm delegate");
        assertEquals(7L, delegate.lastTransactionVersion,
            "transactionVersion must be forwarded verbatim to the kerneljvm delegate");
        assertNotNull(result, "withTransactionId must return a builder");
        assertInstanceOf(JvmUpdateTableTransactionBuilder.class, result,
            "the kerneljvm builder result must be re-wrapped as a JvmUpdateTableTransactionBuilder");
        assertNotSame(wrapper, result,
            "the result must wrap the delegate's returned builder, not be the original wrapper");
    }

    /**
     * kerneljvm builder stub that records the {@code withTransactionId} args and returns a fresh
     * (distinct) builder, mirroring the real builder's fluent contract. All other methods are
     * unused by this test and fail loudly if exercised.
     */
    private static final class RecordingDelegate
            implements kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder {

        private String lastApplicationId;
        private long lastTransactionVersion;

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder withTransactionId(
                String applicationId, long transactionVersion) {
            this.lastApplicationId = applicationId;
            this.lastTransactionVersion = transactionVersion;
            // Return a distinct instance so the wrapper is verified to re-wrap the *returned*
            // builder rather than reuse the receiver.
            return new RecordingDelegate();
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder withUpdatedSchema(
                kerneljvm.io.delta.kernel.types.StructType schema) {
            throw new AssertionError("withUpdatedSchema should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder
                withTablePropertiesAdded(java.util.Map<String, String> properties) {
            throw new AssertionError("withTablePropertiesAdded should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder
                withTablePropertiesRemoved(java.util.Set<String> propertyKeys) {
            throw new AssertionError("withTablePropertiesRemoved should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder
                withClusteringColumns(
                    java.util.List<kerneljvm.io.delta.kernel.expressions.Column> columns) {
            throw new AssertionError("withClusteringColumns should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder withMaxRetries(
                int maxRetries) {
            throw new AssertionError("withMaxRetries should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder
                withLogCompactionInterval(int logCompactionInterval) {
            throw new AssertionError("withLogCompactionInterval should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.Transaction build(
                kerneljvm.io.delta.kernel.engine.Engine engine) {
            throw new AssertionError("build should not be called");
        }
    }
}

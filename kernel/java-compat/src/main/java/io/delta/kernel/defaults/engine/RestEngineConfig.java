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

package io.delta.kernel.defaults.engine;

import java.util.Collections;
import java.util.Map;

/**
 * Java Kernel compatibility adapter for {@link io.delta.unified_kernel.engine.RestEngineConfig}.
 * Transport settings and their defaults are owned by Unified Kernel.
 */
public final class RestEngineConfig {

    private final io.delta.unified_kernel.engine.RestEngineConfig delegate;

    private RestEngineConfig(io.delta.unified_kernel.engine.RestEngineConfig delegate) {
        this.delegate = delegate;
    }

    /** @return a mutable copy of this adapter's Unified Kernel REST configuration. */
    public io.delta.unified_kernel.engine.RestEngineConfig toKernelConfig() {
        return copyConfig(delegate);
    }

    /**
     * @return the maximum number of automatic retries for transient failures on idempotent
     *     requests. {@code 0} disables retries.
     */
    public int maxRetries() {
        return delegate.maxRetries;
    }

    /**
     * @return whether, after an ambiguous write outcome, the engine reads the object back to
     *     confirm the write landed before treating it as a conflict.
     */
    public boolean verifyOnAmbiguous() {
        return delegate.verifyOnAmbiguous;
    }

    /** @return the client-certificate PEM path for mutual TLS, or {@code null} if unset. */
    public String tlsCertPath() {
        return delegate.tlsCertPath;
    }

    /** @return the client private-key PEM path for mutual TLS, or {@code null} if unset. */
    public String tlsKeyPath() {
        return delegate.tlsKeyPath;
    }

    /** @return the CA-bundle PEM path used to verify the server, or {@code null} if unset. */
    public String tlsCaPath() {
        return delegate.tlsCaPath;
    }

    /**
     * @return whether server certificate hostname mismatches are accepted. Defaults to
     *     {@code false}; certificate trust and validity checks remain enabled.
     */
    public boolean tlsAllowInvalidHostnames() {
        return delegate.tlsAllowInvalidHostnames;
    }

    /**
     * @return comma-separated {@code host=ip:port} DNS overrides bypassing the system
     *     resolver, or {@code null} if unset.
     */
    public String tlsDnsOverride() {
        return delegate.tlsDnsOverride;
    }

    /** @return the per-request timeout in seconds, or {@code null} to use the default. */
    public Long tlsTimeoutSecs() {
        return delegate.tlsTimeoutSecs;
    }

    /**
     * @return additional static headers attached to every request, in insertion order.
     *     Never {@code null}.
     */
    public Map<String, String> staticHeaders() {
        return Collections.unmodifiableMap(delegate.staticHeaders);
    }

    /** @return a config with all defaults. */
    public static RestEngineConfig defaults() {
        return builder().build();
    }

    /** @return a new builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** @return a builder pre-populated with this config's values. */
    public Builder toBuilder() {
        return new Builder(toKernelConfig());
    }

    /** Builder for {@link RestEngineConfig}. */
    public static final class Builder {
        private final io.delta.unified_kernel.engine.RestEngineConfig delegate;

        private Builder() {
            this(new io.delta.unified_kernel.engine.RestEngineConfig());
        }

        private Builder(io.delta.unified_kernel.engine.RestEngineConfig delegate) {
            this.delegate = delegate;
        }

        /** Set the maximum automatic retries for transient failures (default {@code 0}). */
        public Builder maxRetries(int maxRetries) {
            delegate.maxRetries = maxRetries;
            return this;
        }

        /** Enable reading an object back after an ambiguous write (default {@code false}). */
        public Builder verifyOnAmbiguous(boolean verifyOnAmbiguous) {
            delegate.verifyOnAmbiguous = verifyOnAmbiguous;
            return this;
        }

        /**
         * Configure mutual TLS. All three paths must be supplied together; supplying only
         * some is rejected at engine construction.
         */
        public Builder mutualTls(String certPath, String keyPath, String caPath) {
            delegate.tlsCertPath = certPath;
            delegate.tlsKeyPath = keyPath;
            delegate.tlsCaPath = caPath;
            return this;
        }

        /**
         * Accept server certificate hostname mismatches for test environments (default
         * {@code false}). Certificate trust and validity checks remain enabled. With rustls,
         * verification uses webpki with system roots loaded when the client is built plus the
         * configured CA certificate.
         *
         * @param allowInvalidHostnames whether to skip the certificate hostname check
         * @return this builder
         */
        public Builder allowInvalidHostnames(boolean allowInvalidHostnames) {
            delegate.tlsAllowInvalidHostnames = allowInvalidHostnames;
            return this;
        }

        /** Set comma-separated {@code host=ip:port} DNS overrides. */
        public Builder dnsOverride(String dnsOverride) {
            delegate.tlsDnsOverride = dnsOverride;
            return this;
        }

        /** Set the per-request timeout in seconds. */
        public Builder timeoutSecs(long timeoutSecs) {
            delegate.tlsTimeoutSecs = timeoutSecs;
            return this;
        }

        /** Add a static header attached to every request. */
        public Builder header(String name, String value) {
            delegate.staticHeaders.put(name, value);
            return this;
        }

        /** @return an immutable {@link RestEngineConfig}. */
        public RestEngineConfig build() {
            return new RestEngineConfig(copyConfig(delegate));
        }
    }

    private static io.delta.unified_kernel.engine.RestEngineConfig copyConfig(
            io.delta.unified_kernel.engine.RestEngineConfig source) {
        io.delta.unified_kernel.engine.RestEngineConfig copy =
            new io.delta.unified_kernel.engine.RestEngineConfig();
        copy.maxRetries = source.maxRetries;
        copy.verifyOnAmbiguous = source.verifyOnAmbiguous;
        copy.tlsCertPath = source.tlsCertPath;
        copy.tlsKeyPath = source.tlsKeyPath;
        copy.tlsCaPath = source.tlsCaPath;
        copy.tlsAllowInvalidHostnames = source.tlsAllowInvalidHostnames;
        copy.tlsDnsOverride = source.tlsDnsOverride;
        copy.tlsTimeoutSecs = source.tlsTimeoutSecs;
        copy.staticHeaders.putAll(source.staticHeaders);
        return copy;
    }
}

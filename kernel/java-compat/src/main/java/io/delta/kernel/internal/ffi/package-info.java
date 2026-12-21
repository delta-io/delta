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

/**
 * Parent namespace for the Rust-kernel (FFI) backend.
 *
 * <p>The sole Rust backend lives under {@link io.delta.kernel.internal.ffi.jnr},
 * which binds {@code libdelta_kernel_ffi.so} through JNR-FFI and supplies
 * concrete {@code Jnr{Snapshot,Scan,ScanBuilder,SnapshotBuilder}} classes that
 * implement the public {@link io.delta.kernel.Snapshot},
 * {@link io.delta.kernel.Scan}, {@link io.delta.kernel.SnapshotBuilder}, and
 * {@link io.delta.kernel.ScanBuilder} surfaces directly. Cross-backend
 * composition logic -- URL-decoded {@code dataPath},
 * {@link io.delta.kernel.internal.actions.Metadata} /
 * {@link io.delta.kernel.internal.actions.Protocol} build-up, residual-filter
 * split, scan-state row composition -- lives in those concrete classes.
 *
 * <p>Static wrappers over the raw {@code lib.*} downcalls are the {@code *FFI}
 * classes in {@link io.delta.kernel.internal.ffi.jnr}. See the README's "Naming conventions".
 *
 * <p>The JVM backend at {@link io.delta.kernel.internal.jvm} has its own
 * single-backend {@code Jvm{Scan,ScanBuilder,Snapshot,SnapshotBuilder}} classes
 * and does not use this package.
 */
package io.delta.kernel.internal.ffi;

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

package io.delta.kernel.acceptance.defaultengine;

import io.delta.kernel.acceptance.AcceptanceWorkloadsTestBase;
import io.delta.kernel.acceptance.SkippedTestList;
import io.delta.kernel.acceptance.WorkloadRunner;

/** Acceptance-workloads runner for the Java Kernel DefaultEngine backend. */
public final class DefaultEngineAcceptanceWorkloadsTest extends AcceptanceWorkloadsTestBase {

  private final DefaultEngineWorkloadRunner runner = new DefaultEngineWorkloadRunner();
  private final DefaultEngineSkipList skipList = new DefaultEngineSkipList();

  @Override
  protected WorkloadRunner<?> runner() {
    return runner;
  }

  @Override
  protected SkippedTestList skipList() {
    return skipList;
  }
}

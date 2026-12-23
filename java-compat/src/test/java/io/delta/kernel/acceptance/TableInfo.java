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

package io.delta.kernel.acceptance;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

/** A case's {@code table_info.json} (absent for corrupt/error tables). */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class TableInfo {

  /** Human-readable table name, used to identify the case in test names. */
  public String name;

  /** Overrides the default {@code <case>/delta} table root when present (e.g. an {@code s3://} URI). */
  public String tablePath;

  public List<String> tags;
}

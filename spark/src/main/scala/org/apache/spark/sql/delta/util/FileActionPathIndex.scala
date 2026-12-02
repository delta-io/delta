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

package org.apache.spark.sql.delta.util

import java.util.HashMap

import org.apache.spark.sql.delta.actions.FileAction

private[delta] trait FileActionPathIndex {
  def foreachMatch(indexed: Iterator[FileAction], probes: => Iterator[FileAction])(
      matched: (Long, Boolean, FileAction) => Unit): Unit
}

/** Matches paths from materialized actions using a bounded driver-side index. */
private[delta] object FileActionPathIndex extends FileActionPathIndex {
  // The map retains references to existing actions. A full batch takes roughly 5 MiB on a
  // JVM with compressed references and needs one scan of the opposite side.
  val MaxInMemoryEntries = 128 * 1024

  override def foreachMatch(indexed: Iterator[FileAction], probes: => Iterator[FileAction])(
      matched: (Long, Boolean, FileAction) => Unit): Unit = {
    val batch = new HashMap[String, FileAction]()
    while (indexed.hasNext) {
      batch.clear()
      while (batch.size() < MaxInMemoryEntries && indexed.hasNext) {
        val file = indexed.next()
        batch.put(file.path, file)
      }
      probes.foreach { file =>
        val entry = batch.get(file.path)
        if (entry != null) matched(entry.getFileSize, entry.dataChange, file)
      }
    }
  }
}

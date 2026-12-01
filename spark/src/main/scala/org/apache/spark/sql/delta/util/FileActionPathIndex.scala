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

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import scala.util.Using
import scala.util.control.NonFatal

import org.rocksdb.{BlockBasedTableConfig, LRUCache, Options, RocksDB, RocksDBException, WriteOptions}

import org.apache.spark.SparkEnv
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.streaming.state.RocksDBLoader
import org.apache.spark.util.{Utils => SparkUtils}

/** A temporary index of the smaller side of a file-action comparison. */
private[delta] object FileActionPathIndex extends Logging {
  case class Entry(size: Long, dataChange: Boolean)

  // For materialized actions, the map retains references to path strings already in the commit.
  val MaxInMemoryEntries = 4096

  def calculate[T](indexSize: Long, forceDisk: Boolean)(compute: Boolean => T): T = {
    if (!forceDisk && indexSize <= MaxInMemoryEntries) return compute(false)
    try {
      compute(true)
    } catch {
      case e @ (_: IOException | _: RocksDBException | _: LinkageError) =>
        // Ordinary commits calculate telemetry after writing the log. Restart with fresh counters
        // and replay the materialized actions in bounded batches if local storage is unavailable.
        logWarning("Could not use the local file metrics index. Retrying in memory.", e)
        compute(false)
    }
  }

  def withLookup(
      entries: Iterator[(String, Entry)],
      onDisk: Boolean)(probe: (String => Option[Entry]) => Unit): Unit = {
    if (!onDisk) {
      // Each side has at most one action per path. Each matching pair belongs to exactly one batch.
      while (entries.hasNext) {
        val batch = entries.take(MaxInMemoryEntries).toMap
        probe(batch.get)
      }
      return
    }

    try {
      RocksDBLoader.loadLibrary()
    } catch {
      case NonFatal(e) => throw new IOException("Could not load RocksDB for file metrics", e)
    }
    val root = Paths.get(SparkUtils.getLocalDir(SparkEnv.get.conf))
    val dir = Files.createTempDirectory(root, "delta-file-metrics-")
    SparkUtils.tryWithSafeFinally {
      Using.Manager { use =>
        val mib = 1024L * 1024
        val cache = use(new LRUCache(8 * mib))
        val options = use(new Options())
        options.setCreateIfMissing(true)
          .setWriteBufferSize(2 * mib)
          .setMaxWriteBufferNumber(2)
          .setMaxOpenFiles(16)
          .setTableFormatConfig(new BlockBasedTableConfig()
            .setBlockCache(cache).setCacheIndexAndFilterBlocks(true))
        val writes = use(new WriteOptions()).setDisableWAL(true)
        val db = use(RocksDB.open(options, dir.toString))
        val value = ByteBuffer.allocate(java.lang.Long.BYTES + 1)
        entries.foreach { case (path, entry) =>
          value.putLong(0, entry.size)
          value.put(java.lang.Long.BYTES, if (entry.dataChange) 1.toByte else 0.toByte)
          db.put(writes, path.getBytes(UTF_8), value.array())
        }
        probe { path =>
          Option(db.get(path.getBytes(UTF_8))).map { bytes =>
            val stored = ByteBuffer.wrap(bytes)
            Entry(stored.getLong(), stored.get() != 0)
          }
        }
      }.get
    } {
      SparkUtils.deleteRecursively(dir.toFile)
    }
  }
}

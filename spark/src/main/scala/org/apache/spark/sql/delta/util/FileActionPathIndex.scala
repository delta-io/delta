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

import scala.collection.LinearSeq

import org.apache.spark.sql.delta.actions.{Action, AddFile, FileAction, RemoveFile}

private[delta] trait FileActionPathIndex {
  def foreachMatch(indexed: Iterator[FileAction], probes: => Iterator[FileAction])(
      matched: (Long, Boolean, FileAction) => Unit): Unit
}

/** Matches paths from materialized actions using a bounded driver-side index. */
private[delta] object FileActionPathIndex extends FileActionPathIndex {
  // The map retains references to existing actions. A full batch takes roughly 5 MiB on a
  // JVM with compressed references and needs one scan of the opposite side.
  val MaxInMemoryEntries = 128 * 1024

  /** A retry or commit preparation can replace, drop or insert a file action. */
  def sameMetricInputs(source: Seq[Action], committed: Seq[Action]): Boolean = {
    def files(actions: Seq[Action]) = actions.iterator.collect {
      case a: AddFile => a
      case r: RemoveFile => r
    }
    val left = files(source)
    val right = files(committed)
    while (left.hasNext && right.hasNext) {
      val a = left.next()
      val b = right.next()
      if (!(a eq b) && (a.getClass != b.getClass || a.path != b.path ||
          a.getFileSize != b.getFileSize || a.dataChange != b.dataChange)) {
        return false
      }
    }
    !left.hasNext && !right.hasNext
  }

  // Function3 boxes both file sizes on each call.
  trait PairConsumer {
    def apply(addSize: Long, dataChange: Boolean, removeSize: Long): Unit
  }

  /** Consume adjacent pairs now. Only the remaining paths need a hash lookup. */
  def foreachMatch(actions: Seq[Action])(matched: PairConsumer): Unit = {
    def unmatched(files: Iterator[Action])(onPair: PairConsumer): Iterator[Action] = {
      // A Scala 2.12 indexed iterator implements head by reading the element again.
      // Buffer a plain iterator so both head and next share one underlying read.
      val input = files.map(identity).buffered
      def consume(add: AddFile, remove: RemoveFile): Boolean = {
        if (add.path != remove.path) return false
        input.next()
        onPair(add.size, add.dataChange, remove.getFileSize)
        true
      }
      input.filterNot {
        case add: AddFile if input.hasNext => input.head match {
          case remove: RemoveFile => consume(add, remove)
          case _ => false
        }
        case remove: RemoveFile if input.hasNext => input.head match {
          case add: AddFile => consume(add, remove)
          case _ => false
        }
        case _ => false
      }
    }

    // Replays need only the part of the input containing unresolved actions of that side.
    // In particular, real additions or removals next to a long block of DV updates do not
    // cause each batch to walk that block again.
    class ResidualRange {
      var count = 0
      private var first = 0
      private var until = 0

      def include(position: Int): Unit = {
        if (count == 0) first = position
        until = position + 1
        count += 1
      }

      lazy val open: () => Iterator[Action] = actions match {
        case indexed: IndexedSeq[Action] =>
          // Scala 2.12 vector views can walk the entire prefix when their iterator is opened.
          () => Iterator.range(first, until).map(indexed.apply)
        case linear: LinearSeq[Action] =>
          val start = linear.drop(first)
          () => start.iterator.take(until - first)
        case _ => () => actions.iterator.slice(first, until)
      }
    }
    val adds = new ResidualRange
    val removes = new ResidualRange
    var position = 0
    var sawPair = false
    unmatched(actions.iterator) { (size, dataChange, removedSize) =>
      position += 2
      sawPair = true
      matched(size, dataChange, removedSize)
    }.foreach { action =>
      action match {
        case _: AddFile => adds.include(position)
        case _: RemoveFile => removes.include(position)
        case _ =>
      }
      position += 1
    }
    if (adds.count == 0 || removes.count == 0) return

    // A valid commit has at most one add and one remove per path. Neither member of an
    // adjacent pair can match a residual action, even if a conflict retry reordered the input.
    def remaining(range: ResidualRange): Iterator[Action] = {
      val input = range.open()
      if (sawPair) unmatched(input)((_, _, _) => ()) else input
    }
    def remainingAdds = remaining(adds).collect { case a: AddFile => a }
    def remainingRemoves = remaining(removes).collect { case r: RemoveFile => r }
    if (adds.count <= removes.count) {
      foreachMatch(remainingAdds, remainingRemoves) { (size, change, remove) =>
        matched(size, change, remove.getFileSize)
      }
    } else {
      foreachMatch(remainingRemoves, remainingAdds) { (size, _, add) =>
        matched(add.getFileSize, add.dataChange, size)
      }
    }
  }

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

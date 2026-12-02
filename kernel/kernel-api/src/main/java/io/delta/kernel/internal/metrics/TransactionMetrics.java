/*
 * Copyright (2025) The Delta Lake Project Authors.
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
package io.delta.kernel.internal.metrics;

import static io.delta.kernel.internal.util.Preconditions.checkArgument;

import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.stats.DeletedRecordCountsHistogram;
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.metrics.FileSizeHistogramResult;
import io.delta.kernel.metrics.TransactionMetricsResult;
import java.util.Optional;

/**
 * Stores the metrics for an ongoing transaction. These metrics are updated and recorded throughout
 * the transaction using this class.
 *
 * <p>At report time, we create an immutable {@link TransactionMetricsResult} from an instance of
 * {@link TransactionMetrics} to capture the metrics collected during the transaction. The {@link
 * TransactionMetricsResult} interface exposes getters for any metrics collected in this class.
 */
public class TransactionMetrics {

  /**
   * @return a fresh TransactionMetrics object with a default tableFileSizeHistogram (with 0 counts)
   */
  public static TransactionMetrics forNewTable() {
    return new TransactionMetrics(Optional.of(FileSizeHistogram.createDefaultHistogram()));
  }

  /**
   * @return a fresh TransactionMetrics object with an initial tableFileSizeHistogram as provided
   */
  public static TransactionMetrics withExistingTableFileSizeHistogram(
      Optional<FileSizeHistogram> tableFileSizeHistogram) {
    return new TransactionMetrics(tableFileSizeHistogram);
  }

  public final Timer totalCommitTimer = new Timer();

  public final Counter commitAttemptsCounter = new Counter();

  private final Counter addFilesCounter = new Counter();

  private final Counter removeFilesCounter = new Counter();

  public final Counter totalActionsCounter = new Counter();

  private final Counter addFilesSizeInBytesCounter = new Counter();

  private final Counter removeFilesSizeInBytesCounter = new Counter();

  // Number of DVs in add files minus the number in remove files. Updates numDeletionVectorsOpt
  // in the post-commit CRC.
  private final Counter numDeletionVectorsDeltaCounter = new Counter();

  // Net change in records deleted through DVs only: add-file DV cardinalities minus remove-file
  // DV cardinalities. Updates numDeletedRecordsOpt in the post-commit CRC.
  private final Counter numDeletedRecordsDeltaCounter = new Counter();

  private DeletedRecordCountsHistogram deletedRecordCountsHistogramDelta =
      DeletedRecordCountsHistogram.empty();

  private Optional<FileSizeHistogram> tableFileSizeHistogram;

  private TransactionMetrics(Optional<FileSizeHistogram> tableFileSizeHistogram) {
    this.tableFileSizeHistogram = tableFileSizeHistogram;
  }

  /**
   * Updates the metrics for a seen AddFile with size {@code addFileSize}. Specifically, updates the
   * file count, table size, deletion-vector metrics, and tableFileSizeHistogram. Note, it does NOT
   * increment totalActionsCounter; this needs to be done separately.
   *
   * @param addFileSize the size of the add file to update the metrics for
   * @param deletionVector the deletion vector attached to the add file, if any
   */
  public void updateForAddFile(
      long addFileSize, Optional<DeletionVectorDescriptor> deletionVector) {
    checkArgument(addFileSize >= 0, "File size must be non-negative, got %s", addFileSize);
    deletedRecordCountsHistogramDelta.applyDvChange(
        deletionVector.map(DeletionVectorDescriptor::getCardinality).orElse(0L), 1);
    addFilesCounter.increment();
    addFilesSizeInBytesCounter.increment(addFileSize);
    deletionVector.ifPresent(
        dv -> {
          numDeletionVectorsDeltaCounter.increment();
          numDeletedRecordsDeltaCounter.increment(dv.getCardinality());
        });
    tableFileSizeHistogram.ifPresent(histogram -> histogram.insert(addFileSize));
  }

  /**
   * Updates the metrics for a seen RemoveFile with size {@code removeFileSize}. Specifically,
   * updates the file count, table size, deletion-vector metrics, and tableFileSizeHistogram. Note,
   * it does NOT increment totalActionsCounter; this needs to be done separately.
   *
   * @param removeFileSize the size of the remove file to update the metrics for
   * @param deletionVector the deletion vector attached to the remove file, if any
   */
  public void updateForRemoveFile(
      long removeFileSize, Optional<DeletionVectorDescriptor> deletionVector) {
    checkArgument(removeFileSize >= 0, "File size must be non-negative, got %s", removeFileSize);
    deletedRecordCountsHistogramDelta.applyDvChange(
        deletionVector.map(DeletionVectorDescriptor::getCardinality).orElse(0L), -1);
    removeFilesCounter.increment();
    removeFilesSizeInBytesCounter.increment(removeFileSize);
    deletionVector.ifPresent(
        dv -> {
          numDeletionVectorsDeltaCounter.increment(-1);
          numDeletedRecordsDeltaCounter.increment(-dv.getCardinality());
        });
    tableFileSizeHistogram.ifPresent(histogram -> histogram.remove(removeFileSize));
  }

  /**
   * Resets any action metrics for a failed commit to prepare them for retrying. Specifically,
   *
   * <ul>
   *   <li>Resets addFilesCounter, removeFilesCounter, totalActionsCounter,
   *       addFilesSizeInBytesCounter, removeFilesSizeInBytesCounter,
   *       numDeletionVectorsDeltaCounter, and numDeletedRecordsDeltaCounter to 0
   *   <li>Clears the deleted-record histogram delta so retried actions are counted once
   *   <li>Sets tableFileSizeHistogram to a copy of {@code rebasedTableFileSizeHistogram}, the
   *       table's histogram as of the winning commit this transaction rebased onto. When that is
   *       empty we don't know the distribution to retry against, so the histogram is dropped.
   * </ul>
   *
   * Action counters / tableFileSizeHistogram may be partially incremented if an action iterator is
   * not read to completion (i.e. if an exception interrupts a file write). This allows us to reset
   * the counters so that we can increment them correctly from 0 on a retry.
   */
  public void resetActionMetricsForRetry(
      Optional<FileSizeHistogram> rebasedTableFileSizeHistogram) {
    addFilesCounter.reset();
    addFilesSizeInBytesCounter.reset();
    removeFilesCounter.reset();
    totalActionsCounter.reset();
    removeFilesSizeInBytesCounter.reset();
    numDeletionVectorsDeltaCounter.reset();
    numDeletedRecordsDeltaCounter.reset();
    deletedRecordCountsHistogramDelta = DeletedRecordCountsHistogram.empty();
    // Copy so that a later failed attempt cannot modify the histogram we would retry from again.
    tableFileSizeHistogram =
        rebasedTableFileSizeHistogram.map(
            histogram ->
                FileSizeHistogram.fromFileSizeHistogramResult(
                    histogram.captureFileSizeHistogramResult()));
  }

  public TransactionMetricsResult captureTransactionMetricsResult() {
    return new TransactionMetricsResult() {

      final long totalCommitDurationNs = totalCommitTimer.totalDurationNs();
      final long numCommitAttempts = commitAttemptsCounter.value();
      final long numAddFiles = addFilesCounter.value();
      final long totalAddFilesSizeInBytes = addFilesSizeInBytesCounter.value();
      final long numRemoveFiles = removeFilesCounter.value();
      final long numTotalActions = totalActionsCounter.value();
      final long totalRemoveFileSizeInBytes = removeFilesSizeInBytesCounter.value();
      final long numDeletionVectorsDelta = numDeletionVectorsDeltaCounter.value();
      final long numDeletedRecordsDelta = numDeletedRecordsDeltaCounter.value();
      final long[] histogramDelta = deletedRecordCountsHistogramDelta.getCounts();
      final Optional<FileSizeHistogramResult> tableFileSizeHistogramResult =
          tableFileSizeHistogram.map(FileSizeHistogram::captureFileSizeHistogramResult);

      @Override
      public long getTotalCommitDurationNs() {
        return totalCommitDurationNs;
      }

      @Override
      public long getNumCommitAttempts() {
        return numCommitAttempts;
      }

      @Override
      public long getNumAddFiles() {
        return numAddFiles;
      }

      @Override
      public long getNumRemoveFiles() {
        return numRemoveFiles;
      }

      @Override
      public long getNumTotalActions() {
        return numTotalActions;
      }

      @Override
      public long getTotalAddFilesSizeInBytes() {
        return totalAddFilesSizeInBytes;
      }

      @Override
      public long getTotalRemoveFilesSizeInBytes() {
        return totalRemoveFileSizeInBytes;
      }

      @Override
      public long getNumDeletionVectorsDelta() {
        return numDeletionVectorsDelta;
      }

      @Override
      public long getNumDeletedRecordsDelta() {
        return numDeletedRecordsDelta;
      }

      @Override
      public Optional<long[]> getDeletedRecordCountsHistogramDelta() {
        return Optional.of(histogramDelta.clone());
      }

      @Override
      public Optional<FileSizeHistogramResult> getTableFileSizeHistogram() {
        return tableFileSizeHistogramResult;
      }
    };
  }

  @Override
  public String toString() {
    return String.format(
        "TransactionMetrics(totalCommitTimer=%s, commitAttemptsCounter=%s, addFilesCounter=%s, "
            + "removeFilesCounter=%s, totalActionsCounter=%s, totalAddFilesSizeInBytes=%s,"
            + "totalRemoveFilesSizeInBytes=%s, numDeletionVectorsDelta=%s, "
            + "numDeletedRecordsDelta=%s, tableFileSizeHistogram=%s)",
        totalCommitTimer,
        commitAttemptsCounter,
        addFilesCounter,
        removeFilesCounter,
        totalActionsCounter,
        addFilesSizeInBytesCounter,
        removeFilesSizeInBytesCounter,
        numDeletionVectorsDeltaCounter,
        numDeletedRecordsDeltaCounter,
        tableFileSizeHistogram);
  }
}

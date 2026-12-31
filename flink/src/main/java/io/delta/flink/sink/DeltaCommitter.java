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

package io.delta.flink.sink;

import io.delta.flink.table.DeltaTable;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkCommitterMetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Committer is responsible for committing the data staged by the CommittingSinkWriter in the
 * second step of a two-phase commit protocol.
 *
 * <p>A commit must be idempotent: If some failure occurs in Flink during commit phase, Flink will
 * restart from the last successful checkpoint and re-attempt to commit all committables. There are
 * two cases of failures:
 *
 * <ol>
 *   <li>Flink fails before completing checkpoint N. In this case, Flink discards all committables
 *       related to checkpoint N, and restart from reading the rows after checkpoint N-1. Flink
 *       calls the writer and committer to re-create the committables. Old committables are simply
 *       discarded. As the changes in checkpoint N is not written to Delta table, no special
 *       handling is needed in DeltaSink/DeltaCommitter.
 *   <li>Flink fails after completing checkpoint N. In this case, the changes in checkpoint N has
 *       been written to the Delta table. Flink will load committables from the persisted checkpoint
 *       N and replay them. This will cause the changes in checkpoint N to be inserted twice into
 *       Delta table as duplicated add files. We rely on Delta to auto dedup these duplicated add
 *       files. See @link{io.delta.kernel.TransactionBuilder::withTransactionId}
 * </ol>
 *
 * NOTE: Unlike IcebergCommitter, which writes the checkpoint ID into snapshot to prevent a data
 * file from being added twice to the table, DeltaCommitter relies on Delta protocol (transaction
 * identifier) to handle duplicated files. Thus we don't explicitly write jobId/checkpointId into
 * DeltaLog metadata.
 */
public class DeltaCommitter implements Committer<DeltaCommittable> {

  private static final Logger LOG = LoggerFactory.getLogger(DeltaCommitter.class);

  // The task prefix attached to checkpoint id when multiple sink instances presents
  private final int taskIndex;

  private final DeltaTable deltaTable;
  private final DeltaSinkConf conf;
  private final SinkCommitterMetricGroup metricGroup;
  private final Counter numActionsCommittedCounter;
  private volatile long lastCommitDurationMs;

  private DeltaCommitter(
      int taskIndex,
      DeltaTable deltaTable,
      DeltaSinkConf conf,
      SinkCommitterMetricGroup metricGroup) {
    this.taskIndex = taskIndex;

    this.deltaTable = deltaTable;
    this.conf = conf;
    this.metricGroup = metricGroup;
    this.numActionsCommittedCounter = metricGroup.counter("numActionsCommitted");
    metricGroup.gauge("lastCommitDurationMs", () -> lastCommitDurationMs);
  }

  @Override
  public void commit(Collection<CommitRequest<DeltaCommittable>> committables)
      throws IOException, InterruptedException {
    LOG.debug("Starting commit");
    String targetTableId = DeltaCommittable.targetTableId(deltaTable);
    // Validate the entire replay batch before applying any transaction to this destination.
    // Version 1 committables lack provenance; preserve their existing restore semantics.
    for (CommitRequest<DeltaCommittable> request : committables) {
      DeltaCommittable committable = request.getCommittable();
      String originalTarget = committable.getTargetTableId();
      if (!committable.getDeltaActions().isEmpty()
          && originalTarget != null
          && !originalTarget.equals(targetTableId)) {
        IllegalStateException error =
            new IllegalStateException(
                "Cannot commit restored Delta actions for table "
                    + originalTarget
                    + " to table "
                    + targetTableId
                    + ". Restore with the original destination to finish pending commits.");
        request.signalFailedWithKnownReason(error);
        metricGroup.getNumCommittablesFailureCounter().inc();
        throw error;
      }
    }
    committables.stream()
        .collect(
            Collectors.groupingBy(
                request -> request.getCommittable().getJobId(),
                LinkedHashMap::new,
                Collectors.toList()))
        .values()
        .forEach(
            requests ->
                sortCommittablesByCheckpointId(requests)
                    .forEach(this::commitForSingleCheckpointId));
  }

  @Override
  public void close() throws Exception {
    LOG.debug("Force closing the Committer. Interrupting running table loading");
    // close the DeltaTable will interrupt ongoing operations such as log-replay
    this.deltaTable.close();
  }

  private void commitForSingleCheckpointId(
      long checkpointId, List<CommitRequest<DeltaCommittable>> committables) {
    if (committables.isEmpty()) {
      return;
    }
    // Restored work must keep the transaction identity of the job that created it.
    String committerId =
        String.format("%s-%d", committables.get(0).getCommittable().getJobId(), taskIndex);
    LOG.debug("Committing {} committables on checkpoint {}", committables.size(), checkpointId);
    metricGroup.getNumCommittablesTotalCounter().inc(committables.size());

    deltaTable.refresh();
    StructType latestSchema = deltaTable.getSchema();

    if (!conf.getSchemaEvolutionPolicy().allowEvolve(latestSchema, conf.getSinkSchema())) {
      LOG.error(
          "Invalid schema evolution observed. Sink schema: {}, latest table schema: {}",
          conf.getSinkSchema(),
          latestSchema);
      committables.forEach(
          c -> {
            c.signalFailedWithKnownReason(
                new IllegalStateException("Invalid schema evolution observed"));
            metricGroup.getNumCommittablesFailureCounter().inc();
          });
      throw new IllegalStateException("Invalid schema evolution observed, aborting committing");
    }

    // Merge the watermarks from individual write results. See @{code WriterResultContext} for more
    long[] watermarks =
        committables.stream()
            .map(CommitRequest::getCommittable)
            .map(DeltaCommittable::getContext)
            .map(context -> new long[] {context.getLowWatermark(), context.getHighWatermark()})
            .reduce(
                new long[] {Long.MAX_VALUE, -1L},
                (a, b) -> {
                  a[0] = Math.min(a[0], b[0]);
                  a[1] = Math.max(a[1], b[1]);
                  return a;
                },
                (a, b) -> {
                  a[0] = Math.min(a[0], b[0]);
                  a[1] = Math.max(a[1], b[1]);
                  return a;
                });

    long numActions =
        committables.stream().mapToLong(req -> req.getCommittable().getDeltaActions().size()).sum();

    final CloseableIterable<Row> dataActions =
        new CloseableIterable<Row>() {
          @Override
          public CloseableIterator<Row> iterator() {
            return Utils.toCloseableIterator(
                committables.stream()
                    .flatMap(req -> req.getCommittable().getDeltaActions().stream())
                    .iterator());
          }

          @Override
          public void close() throws IOException {
            // Nothing to close
          }
        };

    long startMs = System.currentTimeMillis();
    try {
      deltaTable.commit(
          dataActions,
          committerId,
          checkpointId,
          Map.of(
              "flink.low-watermark",
              String.valueOf(watermarks[0]),
              "flink.high-watermark",
              String.valueOf(watermarks[1])));
      lastCommitDurationMs = System.currentTimeMillis() - startMs;

      numActionsCommittedCounter.inc(numActions);
      metricGroup.getNumCommittablesSuccessCounter().inc(committables.size());
    } catch (Exception e) {
      lastCommitDurationMs = System.currentTimeMillis() - startMs;
      metricGroup.getNumCommittablesFailureCounter().inc(committables.size());
      committables.forEach(c -> c.signalFailedWithKnownReason(e));
      throw e;
    }
  }

  private TreeMap<Long, List<CommitRequest<DeltaCommittable>>> sortCommittablesByCheckpointId(
      Collection<CommitRequest<DeltaCommittable>> committables) {
    return committables.stream()
        .collect(
            Collectors.groupingBy(
                commitRequest -> commitRequest.getCommittable().getCheckpointId(),
                TreeMap::new,
                Collectors.toList()));
  }

  public static final class Builder {
    private int taskIndex;
    private DeltaTable deltaTable;
    private DeltaSinkConf conf;
    private SinkCommitterMetricGroup metricGroup;

    public Builder() {}

    /** @deprecated The job ID is read from each committable. This method has no effect. */
    @Deprecated
    public Builder withJobId(String jobId) {
      return this;
    }

    public Builder withTaskIndex(int taskIndex) {
      this.taskIndex = taskIndex;
      return this;
    }

    public Builder withDeltaTable(DeltaTable deltaTable) {
      this.deltaTable = deltaTable;
      return this;
    }

    public Builder withConf(DeltaSinkConf conf) {
      this.conf = conf;
      return this;
    }

    public Builder withMetricGroup(SinkCommitterMetricGroup metricGroup) {
      this.metricGroup = metricGroup;
      return this;
    }

    public DeltaCommitter build() {
      Objects.requireNonNull(deltaTable, "deltaTable must not be null");
      Objects.requireNonNull(metricGroup, "metricGroup must not be null");
      Objects.requireNonNull(conf, "conf must not be null");

      return new DeltaCommitter(taskIndex, deltaTable, conf, metricGroup);
    }
  }
}

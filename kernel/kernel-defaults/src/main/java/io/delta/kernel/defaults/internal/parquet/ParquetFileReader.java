/*
 * Copyright (2023) The Delta Lake Project Authors.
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
package io.delta.kernel.defaults.internal.parquet;

import static io.delta.kernel.defaults.internal.parquet.ParquetFilterUtils.toParquetFilter;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.defaults.engine.fileio.InputFile;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.MetadataColumnSpec;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import java.io.IOException;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;

public class ParquetFileReader {
  private final FileIO fileIO;
  private final int maxBatchSize;

  public ParquetFileReader(FileIO fileIO) {
    this.fileIO = requireNonNull(fileIO, "fileIO is null");
    this.maxBatchSize =
        fileIO
            .getConf("delta.kernel.default.parquet.reader.batch-size")
            .map(Integer::valueOf)
            .orElse(1024);
    checkArgument(maxBatchSize > 0, "invalid Parquet reader batch size: %s", maxBatchSize);
  }

  public CloseableIterator<ColumnarBatch> read(
      FileStatus fileStatus, StructType schema, Optional<Predicate> predicate) {

    if (schema.fields().stream()
        .filter(StructField::isMetadataColumn)
        .anyMatch(col -> col.getMetadataColumnSpec() != MetadataColumnSpec.ROW_INDEX)) {
      throw new IllegalArgumentException(
          "The parquet reader does not support metadata columns other than ROW_INDEX");
    }
    final boolean hasRowIndexCol = schema.contains(MetadataColumnSpec.ROW_INDEX);

    return new CloseableIterator<ColumnarBatch>() {
      private final BatchReadSupport readSupport = new BatchReadSupport(maxBatchSize, schema);
      private ParquetBatchRowReader reader;
      private boolean hasNotConsumedNextElement;

      @Override
      public void close() throws IOException {
        Utils.closeCloseables(reader);
      }

      @Override
      public boolean hasNext() {
        initParquetReaderIfRequired();
        try {
          if (hasNotConsumedNextElement) {
            return true;
          }

          hasNotConsumedNextElement = reader.next();
          return hasNotConsumedNextElement;
        } catch (IOException ex) {
          throw new KernelEngineException(
              "Error reading Parquet file: " + fileStatus.getPath(), ex);
        }
      }

      @Override
      public ColumnarBatch next() {
        if (!hasNotConsumedNextElement) {
          throw new NoSuchElementException();
        }
        int batchSize = 0;
        do {
          hasNotConsumedNextElement = false;
          // hasNext reads to row to confirm there is a next element.
          // get the row index only if required by the read schema
          long rowIndex = hasRowIndexCol ? reader.currentRowIndex() : -1;
          readSupport.finalizeCurrentRow(rowIndex);
          batchSize++;
        } while (batchSize < maxBatchSize && hasNext());

        return readSupport.getDataAsColumnarBatch(batchSize);
      }

      private void initParquetReaderIfRequired() {
        if (reader == null) {
          org.apache.parquet.hadoop.ParquetFileReader fileReader = null;
          try {
            InputFile inputFile = fileIO.newInputFile(fileStatus.getPath(), fileStatus.getSize());

            // We need physical schema in order to construct a filter that can be
            // pushed into the `parquet-mr` reader. For that reason read the footer
            // in advance.
            org.apache.parquet.io.InputFile parquetInputFile =
                ParquetIOUtils.createParquetInputFile(inputFile);

            // Seed both the footer read and the read options below with this configuration, so
            // neither constructs a fresh Hadoop Configuration per file. See
            // ParquetIOUtils#parquetConfiguration.
            //
            // This also means that the reader now inherits any parquet-mr options set on the
            // file's Hadoop Configuration, rather than always using the defaults.
            ParquetConfiguration parquetConf = ParquetIOUtils.parquetConfiguration(inputFile);

            ParquetMetadata footer = ParquetIOUtils.readFooter(parquetInputFile, parquetConf);

            MessageType parquetSchema = footer.getFileMetaData().getSchema();
            Optional<FilterPredicate> parquetPredicate =
                predicate.flatMap(predicate -> toParquetFilter(parquetSchema, schema, predicate));

            ParquetReadOptions readOptions =
                ParquetReadOptions.builder(parquetConf)
                    // Disable the record level filtering as the `parquet-mr` evaluates
                    // the filter once the entire record has been materialized. Instead,
                    // we use the predicate to prune the row groups which is more efficient.
                    // In the future, we can consider using the record level filtering if a
                    // native Parquet reader is implemented in Kernel default module.
                    .useRecordFilter(false)
                    .useStatsFilter(true) // only enable the row group level filtering
                    .useBloomFilter(false)
                    .useDictionaryFilter(false)
                    .useColumnIndexFilter(false)
                    .withRecordFilter(
                        parquetPredicate.map(FilterCompat::get).orElse(FilterCompat.NOOP))
                    .build();

            // Pass the already read footer to the reader to avoid reading it again.
            fileReader =
                org.apache.parquet.hadoop.ParquetFileReader.open(
                    parquetInputFile, footer, readOptions, parquetInputFile.newStream());
            // Ownership of fileReader transfers to the row reader, which closes it on close().
            reader = ParquetBatchRowReader.open(fileReader, readOptions, readSupport);
          } catch (IOException e) {
            Utils.closeCloseablesSilently(fileReader, reader);
            throw new KernelEngineException(
                "Error reading Parquet file: " + fileStatus.getPath(), e);
          } catch (RuntimeException e) {
            // Converter construction can fail after the file stream is open.
            Utils.closeCloseablesSilently(fileReader, reader);
            throw e;
          }
        }
      }
    };
  }

  /**
   * Implement a {@link ReadSupport} that will collect the data for each row and return as a {@link
   * ColumnarBatch}.
   */
  public static class BatchReadSupport extends ReadSupport<Object> {
    private final int maxBatchSize;
    private final StructType readSchema;
    private RowRecordCollector rowRecordCollector;

    public BatchReadSupport(int maxBatchSize, StructType readSchema) {
      this.maxBatchSize = maxBatchSize;
      this.readSchema = requireNonNull(readSchema, "readSchema is not null");
    }

    @Override
    public ReadContext init(InitContext context) {
      return new ReadContext(ParquetSchemaUtils.pruneSchema(context.getFileSchema(), readSchema));
    }

    @Override
    public RecordMaterializer<Object> prepareForRead(
        Configuration configuration,
        Map<String, String> keyValueMetaData,
        MessageType fileSchema,
        ReadContext readContext) {
      // Use the requested schema, not the full file schema: when none of the read fields of a
      // struct are stored in the file, it holds the single column retained to read the struct's
      // null state, which the struct's converter must consume.
      rowRecordCollector =
          new RowRecordCollector(maxBatchSize, readSchema, readContext.getRequestedSchema());
      return rowRecordCollector;
    }

    public ColumnarBatch getDataAsColumnarBatch(int batchSize) {
      return rowRecordCollector.getDataAsColumnarBatch(batchSize);
    }

    /** @param fileRowIndex the file row index of the row just processed. */
    public void finalizeCurrentRow(long fileRowIndex) {
      rowRecordCollector.finalizeCurrentRow(fileRowIndex);
    }
  }

  /**
   * Collects the records given by the Parquet reader as columnar data. Parquet reader allows
   * reading data row by row, but {@link ParquetFileReader} wants to expose the data as a columnar
   * batch. Parquet reader takes an implementation of {@link RecordMaterializer} to which it gives
   * data for each column one row at a time. This {@link RecordMaterializer} implementation collects
   * the column values for multiple rows and returns a {@link ColumnarBatch} at the end.
   */
  public static class RowRecordCollector extends RecordMaterializer<Object> {
    private static final Object FAKE_ROW_RECORD = new Object();
    private final RowColumnReader rowRecordGroupConverter;

    public RowRecordCollector(
        int maxBatchSize, StructType readSchema, MessageType requestedSchema) {
      this.rowRecordGroupConverter = new RowColumnReader(maxBatchSize, readSchema, requestedSchema);
    }

    @Override
    public void skipCurrentRecord() {
      super.skipCurrentRecord();
    }

    /**
     * Return a fake object. This is not used by {@link ParquetFileReader}, instead {@link
     * #getDataAsColumnarBatch}} once a sufficient number of rows are collected.
     */
    @Override
    public Object getCurrentRecord() {
      return FAKE_ROW_RECORD;
    }

    @Override
    public GroupConverter getRootConverter() {
      return rowRecordGroupConverter;
    }

    /** Return the data collected so far as a {@link ColumnarBatch}. */
    public ColumnarBatch getDataAsColumnarBatch(int batchSize) {
      return rowRecordGroupConverter.getDataAsColumnarBatch(batchSize);
    }

    /**
     * Finalize the current row.
     *
     * @param fileRowIndex the file row index of the row just processed
     */
    public void finalizeCurrentRow(long fileRowIndex) {
      rowRecordGroupConverter.finalizeCurrentRow(fileRowIndex);
    }
  }
}

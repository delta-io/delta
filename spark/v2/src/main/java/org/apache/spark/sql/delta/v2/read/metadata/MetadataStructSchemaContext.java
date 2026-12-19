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
package org.apache.spark.sql.delta.v2.read.metadata;

import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Optional;
import org.apache.spark.sql.catalyst.expressions.MetadataStructFieldWithLogicalName$;
import org.apache.spark.sql.delta.DeltaParquetFileFormatBase;
import org.apache.spark.sql.delta.RowCommitVersion$;
import org.apache.spark.sql.delta.RowId$;
import org.apache.spark.sql.execution.datasources.FileFormat$;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.Function1;
import scala.collection.immutable.Map;
import scala.collection.immutable.Seq;

/**
 * Schema context for the DSv2 metadata struct with logical name {@code _metadata}.
 *
 * <p>The struct is identified by Spark's metadata-column marker and logical name, so it remains
 * recognizable when its physical name is changed to avoid a user-column collision. Unmarked user
 * fields named {@code _metadata} are treated as ordinary data columns.
 *
 * <p>Single owner of everything needed to materialise the pruned {@code _metadata} struct at read
 * time:
 *
 * <ul>
 *   <li>the pruned struct itself ({@link #getPrunedMetadataStruct()}), parsed out of the requested
 *       read schema;
 *   <li>the physical Parquet read schema ({@link #getParquetReadSchema()}), augmented with
 *       row-tracking helper columns when {@code _metadata.row_id} or {@code
 *       _metadata.row_commit_version} are requested;
 *   <li>data / partition projection ordinals that account for the helper columns inserted between
 *       data and partition columns;
 *   <li>an ordered array of {@link MetadataValueSetterBuilder}s, one per pruned-struct field, that
 *       {@link MetadataStructReadFunction} runs per row to materialise each metadata value.
 * </ul>
 *
 * <p>Constructed via the static {@link #forSchema} factory which returns {@code Optional.empty()}
 * when the requested read schema does not contain a top-level struct with the metadata-column
 * marker and logical name {@code _metadata}.
 *
 * <p>Row tracking is modelled as two specialised setters ({@link RowIdValueSetterBuilder}, {@link
 * RowCommitVersionValueSetterBuilder}) registered alongside generic {@link
 * FileConstantValueSetterBuilder}s for Spark's file-source base fields and any Delta-specific
 * extractors exposed by {@link DeltaParquetFileFormatBase#fileConstantMetadataExtractors}. There is
 * no separate row-tracking schema/resolver class - the row-tracking concern lives entirely inside
 * its setter implementations.
 */
public class MetadataStructSchemaContext implements Serializable {

  /**
   * Logical name of the metadata struct. Use {@link #isMetadataStruct(StructField)} to identify it
   * regardless of collision renaming.
   */
  private static final String METADATA_COLUMN_NAME = FileFormat$.MODULE$.METADATA_NAME();

  private static final String ROW_ID_FIELD_NAME = RowId$.MODULE$.ROW_ID();
  private static final String ROW_COMMIT_VERSION_FIELD_NAME =
      RowCommitVersion$.MODULE$.METADATA_STRUCT_FIELD_NAME();

  /**
   * Matches V1's {@code RowTracking.createMetadataStructFields}, which never assigns the Iceberg
   * reserved parquet field IDs to the materialized helper columns when building the read schema.
   */
  private static final boolean SET_ICEBERG_RESERVED_FIELD_ID = false;

  private final StructType prunedMetadataStruct;
  private final StructType parquetReadSchema;
  private final StructType dataSchema;
  private final StructType partitionSchema;
  private final Seq<Object> dataColumnsOrdinals;
  private final Seq<Object> partitionColumnsOrdinals;
  private final MetadataValueSetterBuilder[] valueSetterBuilders;

  /**
   * Builds a context when {@code readDataSchema} contains a top-level struct carrying Spark's
   * metadata-column marker with logical name {@code _metadata}. The physical field name may differ
   * after collision renaming; unmarked fields named {@code _metadata} are ignored.
   *
   * @param readDataSchema the requested read schema, including the marked, possibly renamed
   *     metadata struct when requested
   * @param partitionSchema the partition columns appended by Spark after the inner read row
   * @param deltaFormat the Delta Parquet format whose {@link
   *     DeltaParquetFileFormatBase#fileConstantMetadataExtractors} drives the file-constant setters
   * @param tableMetadata Kernel table metadata used to resolve the materialised row-tracking
   *     helper-column physical names when row tracking fields are requested
   * @return a present context when a marked metadata struct with logical name {@code _metadata} is
   *     requested, otherwise {@code Optional.empty()}
   */
  public static Optional<MetadataStructSchemaContext> forSchema(
      StructType readDataSchema,
      StructType partitionSchema,
      DeltaParquetFileFormatBase deltaFormat,
      Metadata tableMetadata) {
    return forSchemaWithExtractors(
        readDataSchema,
        partitionSchema,
        deltaFormat.fileConstantMetadataExtractors(),
        tableMetadata);
  }

  /**
   * Internal factory variant that takes the file-constant extractors map directly. Visible for
   * testing - production code should always use {@link #forSchema} which sources the map from
   * {@link DeltaParquetFileFormatBase#fileConstantMetadataExtractors}.
   */
  static Optional<MetadataStructSchemaContext> forSchemaWithExtractors(
      StructType readDataSchema,
      StructType partitionSchema,
      Map<String, Function1<PartitionedFile, Object>> extractors,
      Metadata tableMetadata) {
    StructField metadataColumn =
        Arrays.stream(readDataSchema.fields())
            .filter(MetadataStructSchemaContext::isMetadataStruct)
            .findFirst()
            .orElse(null);
    if (metadataColumn == null || !(metadataColumn.dataType() instanceof StructType)) {
      return Optional.empty();
    }
    StructType prunedMetadata = (StructType) metadataColumn.dataType();
    // Use metadataColumn.name() to preserve user columns when Spark renames the metadata struct
    // to avoid a name collision.
    StructType baseSchema =
        new StructType(
            Arrays.stream(readDataSchema.fields())
                .filter(f -> !metadataColumn.name().equals(f.name()))
                .toArray(StructField[]::new));
    return Optional.of(
        new MetadataStructSchemaContext(
            prunedMetadata, baseSchema, partitionSchema, extractors, tableMetadata));
  }

  private MetadataStructSchemaContext(
      StructType prunedMetadata,
      StructType baseSchema,
      StructType partitionSchema,
      Map<String, Function1<PartitionedFile, Object>> extractors,
      Metadata tableMetadata) {
    this.prunedMetadataStruct = prunedMetadata;
    this.dataSchema = baseSchema;
    this.partitionSchema = partitionSchema;

    boolean rowIdRequested = containsField(prunedMetadata, ROW_ID_FIELD_NAME);
    boolean rowCommitVersionRequested =
        containsField(prunedMetadata, ROW_COMMIT_VERSION_FIELD_NAME);

    // Tag the materialized row-tracking helper columns with Delta's row-tracking column metadata.
    //
    // Why V2 needs this and V1 does not: V1 plans `_metadata.row_id` and
    // `_metadata.row_commit_version` through Spark's FileSourceStrategy, which builds the helper
    // attributes from RowTracking.createMetadataStructFields. Those attributes already carry the
    // metadata, so DeltaColumnMapping.isInternalField recognizes them. V2 builds the Parquet read
    // schema here itself, so the metadata must be attached explicitly. Without it, column mapping
    // (name / id mode) tries to resolve the helper columns against the table schema and fails with
    // DELTA_CANNOT_RESOLVE_COLUMN. With it, they are treated as internal fields and read directly
    // by their physical names.
    StructType augmented = baseSchema;
    int materializedRowIdIdx = -1;
    int rowIndexIdx = -1;
    int materializedRowCommitVersionIdx = -1;

    if (rowIdRequested) {
      String rowIdColumnName =
          MaterializedRowTrackingColumn.MATERIALIZED_ROW_ID.getPhysicalColumnName(
              tableMetadata.getConfiguration());
      augmented =
          augmented.add(
              new StructField(
                  rowIdColumnName,
                  DataTypes.LongType,
                  true,
                  RowId$.MODULE$.columnMetadata(rowIdColumnName, SET_ICEBERG_RESERVED_FIELD_ID)));
      materializedRowIdIdx = augmented.fields().length - 1;

      augmented =
          augmented.add(
              ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME(), DataTypes.LongType, true);
      rowIndexIdx = augmented.fields().length - 1;
    }
    if (rowCommitVersionRequested) {
      String rowCommitVersionColumnName =
          MaterializedRowTrackingColumn.MATERIALIZED_ROW_COMMIT_VERSION.getPhysicalColumnName(
              tableMetadata.getConfiguration());
      augmented =
          augmented.add(
              new StructField(
                  rowCommitVersionColumnName,
                  DataTypes.LongType,
                  true,
                  RowCommitVersion$.MODULE$.columnMetadata(
                      rowCommitVersionColumnName, SET_ICEBERG_RESERVED_FIELD_ID)));
      materializedRowCommitVersionIdx = augmented.fields().length - 1;
    }
    this.parquetReadSchema = augmented;

    int dataLen = baseSchema.fields().length;
    int partitionStart = augmented.fields().length;
    this.dataColumnsOrdinals = buildRangeOrdinals(0, dataLen);
    this.partitionColumnsOrdinals =
        buildRangeOrdinals(partitionStart, partitionStart + partitionSchema.fields().length);

    this.valueSetterBuilders =
        buildValueSetters(
            prunedMetadata,
            extractors,
            materializedRowIdIdx,
            rowIndexIdx,
            materializedRowCommitVersionIdx);
  }

  /**
   * Builds the per-field setter array. Each pruned-struct field maps to either a {@link
   * FileConstantValueSetterBuilder} (driven by {@code
   * DeltaParquetFileFormatBase#fileConstantMetadataExtractors}) or one of the row-tracking setters.
   * Throws {@link IllegalStateException} for any unsupported subfield name - fail-fast at context
   * construction rather than per-row.
   */
  private static MetadataValueSetterBuilder[] buildValueSetters(
      StructType prunedMetadata,
      Map<String, Function1<PartitionedFile, Object>> extractors,
      int materializedRowIdIdx,
      int rowIndexIdx,
      int materializedRowCommitVersionIdx) {
    StructField[] fields = prunedMetadata.fields();
    MetadataValueSetterBuilder[] setters = new MetadataValueSetterBuilder[fields.length];
    for (int i = 0; i < fields.length; i++) {
      String name = fields[i].name();
      if (ROW_ID_FIELD_NAME.equals(name)) {
        setters[i] = new RowIdValueSetterBuilder(materializedRowIdIdx, rowIndexIdx);
      } else if (ROW_COMMIT_VERSION_FIELD_NAME.equals(name)) {
        setters[i] = new RowCommitVersionValueSetterBuilder(materializedRowCommitVersionIdx);
      } else if (extractors.contains(name)) {
        setters[i] = new FileConstantValueSetterBuilder(extractors.apply(name));
      } else {
        throw new IllegalStateException(
            "Unsupported _metadata subfield '"
                + name
                + "': expected a file-source base metadata field exposed by "
                + "DeltaParquetFileFormatBase#fileConstantMetadataExtractors or a row-tracking field "
                + "(row_id, row_commit_version).");
      }
    }
    return setters;
  }

  /** Pruned {@code _metadata} struct type. Field order matches setter / output order. */
  public StructType getPrunedMetadataStruct() {
    return prunedMetadataStruct;
  }

  /**
   * Schema fed to the inner Parquet reader: data columns plus row-tracking helper columns when
   * {@code row_id} / {@code row_commit_version} are requested. The DSv2 read pipeline may further
   * augment this with a deletion-vector column outside the metadata context.
   */
  public StructType getParquetReadSchema() {
    return parquetReadSchema;
  }

  /**
   * Output type of the data-columns projection used to compose {@code data + _metadata +
   * partition}.
   */
  public StructType getDataSchema() {
    return dataSchema;
  }

  public Seq<Object> getDataColumnsOrdinals() {
    return dataColumnsOrdinals;
  }

  public StructType getPartitionSchema() {
    return partitionSchema;
  }

  public Seq<Object> getPartitionColumnsOrdinals() {
    return partitionColumnsOrdinals;
  }

  public boolean hasPartitionColumns() {
    return partitionSchema.fields().length > 0;
  }

  /**
   * Ordered setter array, one per pruned-struct field, used by {@link MetadataStructReadFunction}.
   */
  public MetadataValueSetterBuilder[] getValueSetterBuilders() {
    return valueSetterBuilders;
  }

  private static boolean containsField(StructType struct, String name) {
    return Arrays.stream(struct.fields()).anyMatch(field -> name.equals(field.name()));
  }

  /**
   * Identifies the generated metadata struct even when renamed to avoid a user-column collision.
   *
   * @return true if {@code field} carries Spark's metadata-column marker with logical name {@code
   *     _metadata}
   */
  public static boolean isMetadataStruct(StructField field) {
    scala.Option<scala.Tuple2<StructField, String>> matched =
        MetadataStructFieldWithLogicalName$.MODULE$.unapply(field);
    return matched.isDefined() && METADATA_COLUMN_NAME.equals(matched.get()._2());
  }

  private static Seq<Object> buildRangeOrdinals(int startInclusive, int endExclusive) {
    int len = Math.max(0, endExclusive - startInclusive);
    int[] ordinals = new int[len];
    for (int i = 0; i < len; i++) {
      ordinals[i] = startInclusive + i;
    }
    return scala.Predef.wrapIntArray(ordinals).toList();
  }
}

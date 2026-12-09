package org.apache.spark.sql.delta.v2.read.changelog;

import org.apache.spark.sql.delta.DeltaErrors;
import org.apache.spark.sql.delta.RowTracking$;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table;
import org.apache.spark.sql.delta.v2.read.cdc.CDCSchemaContext;
import org.apache.spark.sql.delta.v2.shims.CatalogV2UtilShims;
import org.apache.spark.sql.delta.v2.utils.SchemaUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Changelog;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.read.LocalScan;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * V2 Changelog implementation for Delta tables.
 *
 * <p>Wraps the {@link DeltaV2Table} resolved by {@code TableCatalog.loadTable(ident)}. The
 * connector-level work (snapshot loads, row tracking validation, metadata-action inspection
 * across the range) is deferred to the read path inside {@link DeltaV2ChangelogBatch}. The schema
 * exposed by {@link #columns()} is the end-version schema. It matches the {@code dataSchema} the
 * scan builds against, so analysis-time column resolution agrees with the per-commit Metadata
 * validation performed at scan planning.
 *
 * <p>Row tracking is required at the table protocol. Without it the SPIP analyzer rule cannot
 * partition by {@code rowId / rowVersion}. Validation is performed by the read path, not here.
 *
 * <p>This class remains public because catalog integration in a sibling package constructs it.
 * The scan builder, scan, and batch implementations stay package-private so callers cannot couple
 * to Delta's internal V2 read path.
 */
public class DeltaV2Changelog implements Changelog {

  private final String tableName;
  private final DeltaV2Table deltaV2Table;
  private final long startVersion;
  private final long endVersion;

  public static final String METADATA_COLUMN = "_metadata";
  public static final String ROW_ID_FIELD = "row_id";
  public static final String ROW_COMMIT_VERSION_FIELD = "row_commit_version";
  public static final StructType METADATA_STRUCT =
      new StructType()
          .add(ROW_ID_FIELD, DataTypes.LongType, false)
          .add(ROW_COMMIT_VERSION_FIELD, DataTypes.LongType, false);

  public DeltaV2Changelog(
      String tableName, DeltaV2Table deltaV2Table, long startVersion, long endVersion) {
    this.tableName = tableName;
    this.deltaV2Table = deltaV2Table;
    this.startVersion = startVersion;
    this.endVersion = endVersion;
  }

  @Override
  public String name() {
    return tableName + " (changes)";
  }

  @Override
  public Column[] columns() {
    // Resolve lazily so catalog construction stays side-effect free. The scan path validates
    // each per-commit Metadata against this same end-version schema.
    Snapshot endSnapshot = deltaV2Table.getSnapshotManager().loadSnapshotAt(endVersion);
    StructType endSchema = endSnapshot.schema();
    StructType cdcSchema = changelogSchema(endSchema);

    return CatalogV2UtilShims.structTypeToV2Columns(cdcSchema);
  }

  static StructType changelogSchema(StructType dataSchema) {
    return CDCSchemaContext.appendNonNullableCDCColumns(
        dataSchema.add(METADATA_COLUMN, METADATA_STRUCT, false));
  }

  // TODO: optimise to false when deletion vectors are guaranteed enabled across the entire
  // [startVersion, endVersion] range. DVs enabled over range produces no carry-overs.
  @Override
  public boolean containsCarryoverRows() {
    return true;
  }

  // TODO: optimise to false when the range is a single commit with no UPDATE/MERGE
  // operations. Requires inspecting the commit's operation type.
  @Override
  public boolean containsIntermediateChanges() {
    return true;
  }

  // This V2 path only consumes AddFile/RemoveFile actions, so an UPDATE always
  // surfaces as a DELETE+INSERT pair sharing the same rowId. Spark derives the
  // pre/post-images via update detection.
  @Override
  public boolean representsUpdateAsDeleteAndInsert() {
    return true;
  }

  /** Empty timestamp windows keep the end snapshot's schema and metadata columns. */
  private Scan emptyScan() {
    Snapshot snapshot = deltaV2Table.getSnapshotManager().loadSnapshotAt(endVersion);
    if (!RowTracking$.MODULE$.isEnabled(snapshot.protocol(), snapshot.metadata())) {
      DeltaErrors.throwChangelogRequiresRowTracking(deltaV2Table.name());
    }
    StructType schema = changelogSchema(snapshot.schema());
    final StructType readSchema = schema;
    return new LocalScan() {
      @Override
      public StructType readSchema() {
        return readSchema;
      }

      @Override
      public InternalRow[] rows() {
        return new InternalRow[0];
      }
    };
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    if (startVersion > endVersion) {
      return this::emptyScan;
    }
    return new DeltaV2ChangelogScanBuilder(deltaV2Table, startVersion, endVersion, options);
  }

  @Override
  public NamedReference[] rowId() {
    return new NamedReference[] {FieldReference.apply("_metadata.row_id")};
  }

  @Override
  public NamedReference rowVersion() {
    return FieldReference.apply("_metadata." + ROW_COMMIT_VERSION_FIELD);
  }
}

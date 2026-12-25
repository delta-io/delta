# Float16 Primitive Type
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/6558**

## Motivation

IEEE 754-2008 16-bit half-precision floating-point numbers (`binary16`, commonly called `float16` or half floats) are widely used in machine learning, scientific computing, and vector-embedding workloads where half the storage and memory bandwidth of 32-bit `float` is desirable. Both [Apache Parquet](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#float16) (since format 2.10.0) and [Apache Arrow](https://github.com/apache/arrow/blob/ece7b3bcbeac1660154e9afc3865026f3ea27018/format/Schema.fbs#L164) natively define a 16-bit IEEE 754 floating-point type.

Delta currently provides only 32-bit (`float`) and 64-bit (`double`) floating-point primitive types. Storing half-precision data as `float` doubles the uncompressed footprint and loses the declared type on round trips, while storing raw 2-byte `binary` values loses numeric semantics, partition value readability, min/max statistics, and data skipping.

This RFC proposes adding a `float16` primitive type gated by a reader-writer table feature. It updates and expands on the earlier draft proposed in [#6557](https://github.com/delta-io/delta/pull/6557) to adopt the current RFC template and define complete reader, writer, statistics, checkpoint, type widening, and cross-feature requirements.

## Feature summary

- Table feature name: `float16-dev`. The temporary `-dev` suffix marks the feature as experimental with no compatibility guarantee while the RFC is proposed; the feature name becomes `float16` when the RFC is accepted.
- Readers and writers, or writers only: Readers and writers. An old reader that ignores the feature cannot parse `"float16"` in `metaData.schemaString`, cannot decode the Parquet `FIXED_LEN_BYTE_ARRAY(2)` `FLOAT16` physical representation, and cannot parse or compare `float16` partition values or `minValues`/`maxValues` statistics. Gating on both `readerFeatures` and `writerFeatures` guarantees older readers and writers fail cleanly at the protocol check.
- Minimum protocol versions: Reader version 3, writer version 7.
- Required features: None.
- Features it can't be used with: None at the table-feature level, except `float16` fields MUST NOT be used in tables where `icebergCompatV1`, `icebergCompatV2`, `icebergCompatV3`, or `icebergWriterCompatV1` is enabled (Apache Iceberg V1–V3 has no standalone `float16` primitive type, and `icebergWriterCompatV1` additionally restricts tables to an explicit feature allow-list that does not include `float16`).
- Supported vs enabled: There is no table property. Being supported (present in `protocol.readerFeatures` and `protocol.writerFeatures`) makes the feature active. A table MAY contain a `float16` field at any nesting depth only when the feature is supported.
- Table properties: None.

## Compatibility

| Case | Outcome |
|-|-|
| Old reader, table with this feature | Fails cleanly: the protocol check rejects the unknown reader feature. |
| Old writer, table with this feature | Fails cleanly: the protocol check rejects the unknown writer feature. |
| New reader, table without this feature | Works correctly. The table has no `float16` columns; if a malformed schema contains `float16` without the feature, the reader rejects the table. |
| New writer, table without this feature | Works correctly. The writer MUST add the feature to `readerFeatures` and `writerFeatures` in the same commit as, or earlier than, the first schema containing a `float16` field. |
| Existing table that enables the feature (mix of old and new files) | Works correctly. Files written before a `float16` column was added do not contain that column and are read as `null` for that column, as for any added column. |
| Checkpoint writer that doesn't know the feature | Fails cleanly: it is rejected by the protocol check as a writer. |
| Reader that supports `typeWidening` without `float16`, table with both features | Fails cleanly: the protocol check rejects the unknown `float16` reader feature. Writers MUST NOT remove `float16` while any `delta.typeChanges` entry references `float16` or any active data file stores a physical `float16` column. |

## Interactions with other features

| Feature | Interaction |
|-|-|
| Column mapping | `float16` columns receive physical names and field IDs like any other primitive column (in both `name` and `id` modes) |
| Deletion vectors | None, because deletion vectors identify row positions independently of column types. |
| Checkpoints (classic, multi-part, V2, sidecars) | `partitionValues_parsed` and `stats_parsed` store `float16` fields using the Parquet `FLOAT16` mapping (`FIXED_LEN_BYTE_ARRAY(2)` with `FLOAT16` logical type). Readers using Parquet footer statistics on checkpoints MUST handle `NaN` safely and MUST NOT use deprecated Parquet `min`/`max` fields. |
| Log compaction | None, because no new actions are introduced. |
| Metadata cleanup and VACUUM | None, because no new file types or actions are introduced. |
| Version checksum (`.crc`) | None, because `metaData.schemaString` is carried unchanged in `.crc` files. |
| Action reconciliation | None, because no new actions are introduced. |
| Row tracking | None, because row IDs and row commit versions are independent of column types. |
| Change data feed | Change data files store `float16` columns using the same Parquet `FLOAT16` mapping as data files, and `cdc` actions serialize `float16` `partitionValues` using the same partition value format as `add` actions. |
| Domain metadata | None, because this feature introduces no metadata domains. (`delta.clustering` domain metadata may reference `float16` column paths; see Clustering below.) |
| In-commit timestamps | None, because commit timestamps are independent of column types. |
| Type widening | Matches `float -> double` widening behavior: when both `float16` and `typeWidening` are supported and `delta.enableTypeWidening` is `true`, a `float16` field MAY be widened to `float` or `double` (both are lossless IEEE 754 conversions). Narrowing to `float16` and integer-to-`float16` widening (such as `byte -> float16`) are not permitted. Removing `float16` requires rewriting any active data files that still physically store `float16` and clearing `float16` entries from `delta.typeChanges`. |
| Generated columns, CHECK constraints, invariants, default columns, identity columns | No protocol-level restriction for generated columns, `CHECK` constraints, invariants, or default columns. A `float16` column MUST NOT be an identity column because identity columns must be of type `long`. |
| Clustering and partitioning | A `float16` column can be a partition column using the partition value serialization format below, and can be a clustering column because `minValues` and `maxValues` statistics are defined for `float16`. Clustering and partitioning remain mutually exclusive. |
| Statistics and data skipping | `nullCount`, `minValues`, and `maxValues` are supported for `float16` fields (top-level and nested in structs), following the same general rules as `float` and `double`, with `NaN`-safe handling in JSON `stats`, Parquet `stats_parsed`, and Parquet footer statistics. |
| IcebergCompatV1/V2/V3, Iceberg writer compat | Blocked. Apache Iceberg V1, V2, and V3 have no standalone `float16` primitive type. When `icebergCompatV1`, `icebergCompatV2`, `icebergCompatV3`, or `icebergWriterCompatV1` is enabled, writers MUST reject any schema containing a `float16` field at any nesting depth and any `delta.typeChanges` entry involving `float16`. |
| Catalog-managed tables | None, because commit ratification and publishing are independent of column types. |
| Collations, variant, timestamp without timezone, other types | No interaction with collations or `timestamp_ntz`. `float16` values inside a `variant` column are governed by the Parquet Variant specification and are out of scope. If the proposed [User-Defined Types (UDT)](user-defined-types.md) feature is used, a `udt` whose `sqlType` contains `float16` at any nesting depth requires the `float16` table feature. Integration with the proposed [Iceberg V4 Adaptive Metadata Tree](iceberg-v4-metadata.md) is noted under Open questions. |

## Concurrency

No new actions or fields are introduced. Adding `float16` to the protocol modifies the `protocol` action, and adding or evolving a `float16` column modifies `metaData`, so concurrent transactions conflict under the existing protocol and schema conflict-detection rules.

## Alternatives considered

- **Represent half-precision values using existing `float` or `binary` columns.** Storing `float16` data as 32-bit `float` doubles storage size and loses the original schema type. Storing raw 2-byte `binary` values loses numeric comparison, min/max statistics, data skipping, partition value readability, and interoperability with Parquet's `FLOAT16` logical type.

## Open questions

1. **Adaptive Metadata Tree (AMT).** In the proposed [Iceberg V4 Adaptive Metadata Tree](iceberg-v4-metadata.md) RFC, `float` and `double` columns carry `nan_value_count` in `content_stats`. Should `float16` follow the exact same `content_stats` layout (including `nan_value_count`) once both RFCs progress?
2. **Future Iceberg compatibility.** Apache Iceberg V4 defines `float16` only as an element type of fixed-length `vector(E, D)`, not as a standalone primitive type (see [Iceberg PR 18416](https://github.com/apache/iceberg/pull/18416)). If a future Iceberg specification adds standalone `float16`, compatibility should be addressed in a future `IcebergCompat` version rather than retroactively changing V1–V3.

--------

> ***Add a new section after the [Timestamp without timezone (TimestampNtz)](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#timestamp-without-timezone-timestampntz) section.***

# Float16 Primitive Type

This feature introduces the `float16` primitive data type representing 16-bit IEEE 754-2008 `binary16` (half-precision) floating-point numbers (1 sign bit, 5 exponent bits, 10 significand bits).

A `float16` value can be:
- any finite IEEE 754 `binary16` value (normal or subnormal, in the inclusive range `-65504` to `65504`, including `+0.0` and `-0.0`);
- `+Infinity` or `-Infinity`; or
- `NaN`.

`float16` is permitted anywhere a primitive type is permitted: as a top-level column, as a nested `struct` field, as an `array` `elementType`, and as a `map` `keyType` or `valueType`.

In this section, a *`float16` field* is any position in `metaData.schemaString` whose type is `float16`, found by recursing through `struct` fields, `array.elementType`, `map.keyType`, and `map.valueType`. Unless a rule says otherwise, every requirement below applies to every `float16` field.

## Enablement

To have a `float16` field in a table, the table MUST have Reader Version 3 and Writer Version 7, and the feature name `float16` MUST exist in both `readerFeatures` and `writerFeatures` of the table's `protocol` action.

There is no table property; the feature is active whenever it is supported. A writer MAY add `float16` to the protocol of an existing table at any time, and MUST add it in the same commit as, or an earlier commit than, the first `metaData` whose schema contains a `float16` field.

## Schema

This feature adds no new actions and no new action fields. It adds one primitive type name to the [Schema Serialization Format](#schema-serialization-format):

Type Name | Description
-|-
`float16` | 2-byte (16-bit) IEEE 754-2008 `binary16` half-precision floating-point number. To use this type, a table MUST support the `float16` table feature.

The type name is case-sensitive and MUST be serialized as `"float16"`.

## Reader Requirements for Float16 Primitive Type

When the `float16` feature is not supported (absent from `protocol.readerFeatures` or `protocol.writerFeatures`), readers MUST reject any table whose `metaData.schemaString` contains a `float16` field or whose `delta.typeChanges` metadata references `float16`.

When the `float16` feature is supported, readers MUST:

- Accept `"float16"` in `metaData.schemaString` at any nesting depth, and reject case variants such as `"Float16"` or `"FLOAT16"`.
- Read `float16` columns in data files, change data files, and checkpoint `stats_parsed` and `partitionValues_parsed` structs from Parquet `FIXED_LEN_BYTE_ARRAY(2)` columns annotated with the [`FLOAT16` logical type](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#float16) (2-byte little-endian IEEE 754 `binary16`). Readers MUST reject a `float16` column whose Parquet physical type is not `FIXED_LEN_BYTE_ARRAY(2)` or that is missing the `FLOAT16` logical type annotation.
- When [Type Widening](#type-widening) is also supported and a column was widened from `float16` to `float` or `double`, read older data files storing that column as Parquet `FLOAT16` and convert each value losslessly to the table schema's wider floating-point type (`float` or `double`).
- Parse non-null `float16` partition values from `partitionValues` strings using the format in [Partition Value Serialization](#partition-value-serialization), accepting decimal notation, scientific notation (with `e` or `E`), `"NaN"`, `"Infinity"`, and `"-Infinity"`, treating `null` or the empty string `""` as `null`, and rejecting unparseable strings with an error.
- Compare `float16` partition values and `minValues`/`maxValues` statistics numerically as IEEE 754 `binary16` values (not lexicographically as strings). In JSON `add.stats`, readers MUST handle finite JSON numbers, omitted or `null` bounds (treated as unknown; do not skip the file), and the JSON string tokens `"NaN"`, `"Infinity"`, and `"-Infinity"` (handling `NaN` safely so files containing `NaN` are not incorrectly skipped).
- When evaluating Parquet footer column statistics for `float16` columns (in data files or checkpoint `stats_parsed` / `partitionValues_parsed`), avoid deprecated Parquet `min`/`max` fields (which use unsigned byte order rather than floating-point order), and account for Parquet footer `min_value`/`max_value` excluding `NaN` so that row groups potentially containing `NaN` are not incorrectly skipped.

## Writer Requirements for Float16 Primitive Type

When the `float16` feature is not supported, writers MUST NOT commit a `metaData` whose `schemaString` contains a `float16` field unless the same commit (or an earlier commit) upgrades the table to Reader Version 3 and Writer Version 7 and adds `float16` to both `readerFeatures` and `writerFeatures`.

When the `float16` feature is supported, writers MUST:

- **Schema serialization:** Serialize every `float16` field's type in `metaData.schemaString` as lowercase `"float16"`.
- **Data files, change data files, and maintenance:** Write every `float16` column in data files and change data files (including during inserts, updates, deletes, `OPTIMIZE`, and rewrites) as Parquet `FIXED_LEN_BYTE_ARRAY(2)` annotated with the `FLOAT16` logical type in 2-byte little-endian IEEE 754 `binary16` format, following the [Parquet `FLOAT16` logical type specification](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#float16). When writing Parquet column statistics for `float16`, populate `min_value` and `max_value` per the Parquet specification rather than relying on deprecated `min`/`max`. When [Column Mapping](#column-mapping) is enabled, assign physical names and field IDs to `float16` fields as for any other primitive type.
- **Partition values:** Serialize non-null finite `float16` partition values as a decimal or scientific-notation string that parses back to the exact `float16` value, and non-finite values as `"NaN"`, `"Infinity"`, or `"-Infinity"`. Serialize `null` partition values as JSON `null` (or `""`).
- **Per-file statistics:** Collecting per-file statistics in `add.stats` is optional (unless required by another active feature such as [Clustered Table](#clustered-table)). When collecting statistics for a `float16` field (top-level or nested in structs), writers MAY record `nullCount`, `minValues`, and `maxValues`. For ordering `minValues` and `maxValues`, `NaN` is treated as greater than all finite and infinite values. In JSON `add.stats`, finite `minValues` and `maxValues` MUST be serialized as JSON numbers whose numeric value equals the exact `float16` bound (or, when `tightBounds` is `false`, a value less than or equal to all valid values for `minValues` and greater than or equal to all valid values for `maxValues`). Writers MUST NOT emit a finite `maxValues` bound when a file contains `NaN` (and MUST NOT emit either a finite `minValues` or `maxValues` bound when all non-null values are `NaN`). Whenever a `minValues` or `maxValues` bound is non-finite (`NaN`, `+Infinity`, or `-Infinity`), writers MAY either omit that bound (or write `null`) or serialize it as the JSON string `"NaN"`, `"Infinity"`, or `"-Infinity"`.
- **Checkpoints:** When writing `stats_parsed` or `partitionValues_parsed` in checkpoints (classic, multi-part, V2, or sidecars), store `float16` fields using the Parquet `FLOAT16` mapping (`FIXED_LEN_BYTE_ARRAY(2)` with `FLOAT16` logical type).
- **Type widening:** When [Type Widening](#type-widening) is supported and `delta.enableTypeWidening` is `true`, writers MAY widen a `float16` field to `float` or `double` (matching `float` to `double` widening behavior) and MUST record the change in `delta.typeChanges`. Writers MUST reject narrowing conversions to `float16` (for example, `float` or `double` to `float16`), integer-to-`float16` conversions (such as `byte` to `float16`), and any other unsupported type change to or from `float16`.
- **Unsupported combinations:** Reject declaring a `float16` column as an identity column. When [Iceberg Compatibility V1](#iceberg-compatibility-v1) or [Iceberg Compatibility V2](#iceberg-compatibility-v2) is enabled, reject any schema containing a `float16` field and any `delta.typeChanges` entry involving `float16`.

Writers MUST also meet all reader requirements.

## Removing the feature

Before removing `float16` from `readerFeatures` and `writerFeatures`, a writer MUST ensure that:

1. The current table schema contains no `float16` field at any nesting depth.
2. No `delta.typeChanges` metadata entry in the table schema references `float16`, and no active data file physically stores a `float16` column. (If a `float16` column was previously widened to `float` or `double`, writers MUST rewrite any remaining active data files storing physical `float16` columns to the current schema type and remove the corresponding `delta.typeChanges` entries before removing `float16` from the protocol.)

After `float16` is removed from the protocol, readers MAY assume that neither the current table schema nor any active data file contains a `float16` column.

## Examples

### Table schema with `float16` fields

```json
{
  "type": "struct",
  "fields": [
    { "name": "id", "type": "long", "nullable": false, "metadata": {} },
    { "name": "bucket", "type": "float16", "nullable": true, "metadata": {} },
    { "name": "score", "type": "float16", "nullable": true, "metadata": {} },
    {
      "name": "embedding",
      "type": { "type": "array", "elementType": "float16", "containsNull": false },
      "nullable": true,
      "metadata": {}
    }
  ]
}
```

### Protocol action supporting `float16`

```json
{
  "protocol": {
    "minReaderVersion": 3,
    "minWriterVersion": 7,
    "readerFeatures": ["float16"],
    "writerFeatures": ["float16"]
  }
}
```

### `add` action with `float16` partition value and finite statistics

Plain JSON for the `stats` field:

```json
{
  "numRecords": 4,
  "minValues": {
    "id": 1,
    "score": -2.25
  },
  "maxValues": {
    "id": 4,
    "score": 1.5
  },
  "nullCount": {
    "id": 0,
    "score": 1
  }
}
```

Corresponding `add` action with escaped `stats` JSON string (for a table partitioned by `bucket`):

```json
{
  "add": {
    "path": "bucket=0.5/part-00000-4384565c-4672-4b77-8be6-2dddf3357aa4-c000.snappy.parquet",
    "partitionValues": { "bucket": "0.5" },
    "size": 746,
    "modificationTime": 1780889405939,
    "dataChange": true,
    "stats": "{\"numRecords\":4,\"minValues\":{\"id\":1,\"score\":-2.25},\"maxValues\":{\"id\":4,\"score\":1.5},\"nullCount\":{\"id\":0,\"score\":1}}"
  }
}
```

### `add` action when a `float16` column contains `NaN`

When the `score` column in a data file contains values `[1.5, -2.25, 0.125, NaN, null]` (and the table is not partitioned), `minValues.score` is `-2.25`, while `maxValues.score` is non-finite (`NaN`). Writers MAY either omit `maxValues.score` or serialize it as `"NaN"`, and readers MUST handle both forms.

Plain JSON for `stats` with `maxValues.score` omitted:

```json
{
  "numRecords": 5,
  "minValues": {
    "id": 0,
    "score": -2.25
  },
  "maxValues": {
    "id": 4
  },
  "nullCount": {
    "id": 0,
    "score": 1
  }
}
```

Alternative plain JSON for `stats` using the `"NaN"` string token:

```json
{
  "numRecords": 5,
  "minValues": {
    "id": 0,
    "score": -2.25
  },
  "maxValues": {
    "id": 4,
    "score": "NaN"
  },
  "nullCount": {
    "id": 0,
    "score": 1
  }
}
```

Corresponding `add` action (omitted form):

```json
{
  "add": {
    "path": "part-00000-4384565c-4672-4b77-8be6-2dddf3357aa4-c000.snappy.parquet",
    "partitionValues": {},
    "size": 746,
    "modificationTime": 1780889405939,
    "dataChange": true,
    "stats": "{\"numRecords\":5,\"minValues\":{\"id\":0,\"score\":-2.25},\"maxValues\":{\"id\":4},\"nullCount\":{\"id\":0,\"score\":1}}"
  }
}
```

### Widening a `float16` column to `float` under Type Widening

```json
{
  "name": "score",
  "type": "float",
  "nullable": true,
  "metadata": {
    "delta.typeChanges": [
      {
        "fromType": "float16",
        "toType": "float"
      }
    ]
  }
}
```

## Changes to existing sections

> ***Add a new row to the [Primitive Types](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#primitive-types) table, before `float`.***

Type Name | Description
-|-
float16| 2-byte IEEE 754-2008 half-precision floating-point numbers. To use this type, a table MUST support the `float16` feature. See section [Float16 Primitive Type](#float16-primitive-type) for more information.

> ***Add a new row to the [Partition Value Serialization](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization) table.***

Type | Serialization Format
-|-
float16 | Decimal or scientific-notation string representation of the IEEE 754 `binary16` number (for example, `1.5`, `-2.25`, `0.0`, `6.1035156E-5`), or `NaN`, `Infinity`, or `-Infinity` for non-finite values. To use this type, a table MUST support the `float16` feature. See section [Float16 Primitive Type](#float16-primitive-type) for more information.

> ***Add the following paragraph to the [Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics) section, after the footnote on string and timestamp columns.***

In JSON `stats`, collecting `float16` statistics is optional; finite `minValues` and `maxValues` for a `float16` column MUST be serialized as JSON numbers, while non-finite bounds (`NaN`, `+Infinity`, `-Infinity`) MAY either be omitted (or written as `null`) or serialized as the JSON strings `"NaN"`, `"Infinity"`, or `"-Infinity"`. Readers MUST handle both omitted/`null` bounds and those string tokens. In Parquet `stats_parsed`, `float16` bounds are stored using the Parquet `FLOAT16` mapping. See section [Float16 Primitive Type](#float16-primitive-type) for details.

> ***Add a new row to the [Delta Data Type to Parquet Type Mappings](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-data-type-to-parquet-type-mappings) table, before `float`.***

Delta Type Name | Parquet Physical Type | Parquet Logical Type
-|-|-
float16| `fixed_len_byte_array(2)` | `FLOAT16`

> ***Add a note after the [Delta Data Type to Parquet Type Mappings](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-data-type-to-parquet-type-mappings) table.***

Note that `float16` values are stored in 2-byte little-endian IEEE 754-2008 `binary16` format per the [Parquet `FLOAT16` logical type specification](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#float16). See section [Float16 Primitive Type](#float16-primitive-type).

> ***In [Type Widening](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#type-widening), replace:***
>
> - Floating-point widening:
>   - `Float` -> `Double`
>   - `Byte`, `Short` or `Int` -> `Double`
>
> ***with:***
>
> - Floating-point widening:
>   - `Float16` -> `Float` -> `Double`
>   - `Byte`, `Short` or `Int` -> `Double`

> ***In [Writer Requirements for Type Widening](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-type-widening), replace:***
>
> - Writers must reject applying type changes not supported by [Iceberg V2](https://iceberg.apache.org/spec/#schema-evolution)
>   when either the [Iceberg Compatibility V1](#iceberg-compatibility-v1) or [Iceberg Compatibility V2](#iceberg-compatibility-v2) table feature is supported:
>   - `Byte`, `Short` or `Int` -> `Double`
>   - `Date`  -> `Timestamp without timezone`
>   - Decimal scale increase
>   - `Byte`, `Short`, `Int` or `Long` -> `Decimal`
>
> ***with:***
>
> - Writers must reject applying type changes not supported by [Iceberg V2](https://iceberg.apache.org/spec/#schema-evolution)
>   when either the [Iceberg Compatibility V1](#iceberg-compatibility-v1) or [Iceberg Compatibility V2](#iceberg-compatibility-v2) table feature is supported:
>   - `Float16` -> `Float` or `Double`
>   - `Byte`, `Short` or `Int` -> `Double`
>   - `Date`  -> `Timestamp without timezone`
>   - Decimal scale increase
>   - `Byte`, `Short`, `Int` or `Long` -> `Decimal`

> ***In [Writer Requirements for IcebergCompatV1](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv1), replace:***
>
> - Block adding `Map`/`Array`/`Void` types to the table schema (and, thus, block writing them, too)
>
> ***with:***
>
> - Block adding `Map`/`Array`/`Void`/`Float16` types to the table schema (and, thus, block writing them, too)

Note: [Iceberg Compatibility V2](#iceberg-compatibility-v2) uses an explicit allow-list of permitted data types that already excludes `float16`, so no change to `IcebergCompatV2` is required.

## Appendix changes

> ***Add a new row to the [Valid Feature Names in Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#valid-feature-names-in-table-features) table.***

Feature | Name | Readers or Writers?
-|-|-
[Float16 Primitive Type](#float16-primitive-type) | `float16` | Readers and writers

> ***No changes are required to the [Table Properties](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-properties) table, as this feature introduces no table properties.***

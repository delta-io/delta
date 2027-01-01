# TIME data type
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/8400**

## Motivation

Delta has no type for a time of day. Users store these values as strings, or as timestamps with a placeholder date, which loses type information and makes comparisons and data skipping unreliable.

Parquet and Iceberg both define a time type, and Apache Spark added `TIME(p)` in 4.1 ([SPARK-51162](https://issues.apache.org/jira/browse/SPARK-51162)). There was an earlier request for this type (https://github.com/delta-io/delta/issues/2827) that is now closed.

## Feature summary

- Table feature name: `timeType-preview`. The suffix is `-preview` and not `-dev` because an experimental implementation already writes tables with this name. The name becomes `timeType` when the RFC is accepted.
- Readers and writers, or writers only: Readers and writers. A reader that does not know the type cannot decode the schema string or interpret the Parquet column.
- Minimum protocol versions: Reader version 3, writer version 7.
- Required features: None.
- Features it can't be used with: None. `time(7)` to `time(9)` can't be used with IcebergCompat, see below.
- Supported vs enabled: There is no table property. A table may have a `time(p)` column only when the feature is supported, and being supported makes it active.
- Table properties: None.

## Compatibility

| Case | Outcome |
|-|-|
| Old reader, table with this feature | Fails cleanly: the protocol check rejects the unknown reader feature. |
| Old writer, table with this feature | Fails cleanly: the protocol check rejects the unknown writer feature. |
| New reader, table without this feature | Works correctly. The table has no `time(p)` columns. |
| New writer, table without this feature | Works correctly. The writer must add the feature to the protocol before adding a `time(p)` column. |
| Existing table that enables the feature (mix of old and new files) | Works correctly. Files written before the column was added do not contain it and are read as `null` for that column, as for any added column. |
| Checkpoint writer that doesn't know the feature | Fails cleanly: it is rejected by the protocol check as a writer. |

## Interactions with other features

| Feature | Interaction |
|-|-|
| Column mapping | None, because `time(p)` columns get physical names and field IDs like any other primitive column. |
| Deletion vectors | None, because deletion vectors are independent of column types. |
| Checkpoints (classic, multi-part, V2, sidecars) | `partitionValues_parsed` and `stats_parsed` store `time(p)` fields using the Parquet mapping defined below. |
| Log compaction | None, because no new actions are introduced. |
| Metadata cleanup and VACUUM | None, because no new files or actions are introduced. |
| Version checksum (`.crc`) | None, because the schema string in `metadata` is carried unchanged. |
| Action reconciliation | None, because no new actions are introduced. |
| Row tracking | None, because row tracking is independent of column types. |
| Change data feed | Change data files store `time(p)` columns using the same Parquet mapping as data files. |
| Domain metadata | None. |
| In-commit timestamps | None. |
| Type widening | Not supported. Writers must not change the precision of a `time(p)` field, and must not change a field to or from `time(p)`. |
| Generated columns, CHECK constraints, invariants, default columns, identity columns | No protocol-level restriction. A `time(p)` column cannot be an identity column because identity columns are `long`. |
| Clustering and partitioning | A `time(p)` column can be a partition column, using the partition value format below, and can be a clustering column because min/max statistics are defined. |
| Statistics and data skipping | `nullCount`, `minValues` and `maxValues` are supported. See the statistics section below. |
| IcebergCompatV1/V2/V3, Iceberg writer compat | `time(0)` to `time(6)` map to the Iceberg `time` type and are allowed. `time(7)` to `time(9)` are blocked because Iceberg has no nanosecond time type. Please note that mapping `time(0)` to `time(6)` to the Iceberg type will lose the precision parameter. |
| Catalog-managed tables | None. |
| Collations, variant, timestamp without timezone, other types | `time(p)` values inside a Variant are governed by the Variant specification (spec must be changed to support nanosecond time values) and are out of scope. No interaction with the other types. |

## Concurrency

No new actions or fields are introduced. Adding the feature changes `protocol`, and adding a `time(p)` column changes `metaData`, so these transactions conflict with concurrent transactions exactly as any other protocol or schema change does. There is no new resource to claim.

## Alternatives considered

- **A single microsecond `time` type with no precision.** This is what Iceberg defines and what #2827 proposed. It cannot represent the SQL type `TIME(p)`, so an engine would lose the declared precision on every round trip through the table schema, and it has no path to nanoseconds.
- **Always store nanoseconds in Parquet.** This gives one physical encoding, but files for `time(0)` to `time(6)` would then be unreadable as an Iceberg `time` column, which blocks IcebergCompat for the common case.
- **Integer min/max statistics.** An integer count since midnight is simpler to compare, but Delta already serializes date and timestamp statistics as strings, and Spark's JSON writer already produces strings for this type.
- **No table feature, documented post-facto like `void` and interval types.** Rejected because a reader that does not know the type fails in an engine-specific way or misreads the column as `long`. A reader-writer feature makes old clients fail cleanly.

## Open questions

1. Should `time(7)` to `time(9)` be allowed with IcebergCompat once Iceberg defines a nanosecond time type, through an amendment to this feature or through a new IcebergCompat version?
2. Should a reader that finds digits beyond the declared precision truncate them, as proposed below, or reject the file?
3. How should `time(p)` partition values and statistics be represented in the Iceberg V4 adaptive metadata tree? This should be specified together with that RFC.

--------

> ***Add a new section after the [Timestamp without timezone (TimestampNtz)](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#timestamp-without-timezone-timestampntz) section.***

# Time Type

This feature introduces a data type for a time of day without a date and without a time zone, for example `09:30:00` or `23:59:59.999999999`.

The type is written `time(p)`, where the precision `p` is the number of fractional-second digits and is an integer from 0 to 9. A value is the time elapsed since midnight. The smallest value is `00:00:00` and the largest is `23:59:59.999999999`. A value is not a duration and not an instant, and `24:00:00` and leap seconds are not valid values.

`time(p)` is permitted anywhere a primitive type is permitted: as a top-level column, as a nested struct field, as an array element type, and as a map key or value type.

## Enablement

To have a column of type `time(p)` in a table, the table must have Reader Version 3 and Writer Version 7, and the feature name `timeType` must exist in the table's `readerFeatures` and `writerFeatures`.

There is no table property. A writer may add the feature to the protocol of an existing table at any time, and must add it in the same commit as, or an earlier commit than, the first schema that contains a `time(p)` field.

## Schema

This feature adds no actions and no fields. It adds one parameterized primitive type name to the [Schema Serialization Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format):

Type Name | Description
-|-
time(p) | Time of day without a date or a time zone, with `p` fractional-second digits. `p` is an integer from 0 to 9 and must always be present.

The type name is case-sensitive and is serialized as `time(p)` with no whitespace, for example `time(6)`.

## Reader Requirements for Time Type

When the feature is supported, readers must:

- Accept `time(p)` for every `p` from 0 to 9 in `metaData.schemaString`, and reject a `time` type name with a missing or out-of-range precision.
- Read a `time(p)` column from a Parquet `int64` column annotated with the `TIME` logical type, in microseconds or nanoseconds since midnight according to the annotation's unit.
- Truncate a stored value that has digits beyond the declared precision down to the declared precision.
- Parse partition values and `minValues`/`maxValues` statistics using the string format defined below, accepting any number of fractional digits from 0 to 9.
- Compare partition values and statistics as time values, not as strings.

## Writer Requirements for Time Type

When the feature is supported, writers must:

- Serialize the type of every `time(p)` field in `metaData.schemaString` as `time(p)` with the field's declared precision.
- Write a `time(p)` column as a Parquet `int64` column with the logical type `TIME(isAdjustedToUTC = false, unit = MICROS)` for `p` from 0 to 6, and `TIME(isAdjustedToUTC = false, unit = NANOS)` for `p` from 7 to 9.
- Write only values from `00:00:00` to `23:59:59.999999999` that have no non-zero digits beyond the declared precision, and reject any other value.
- Serialize partition values and `minValues`/`maxValues` statistics using the string format defined below.
- Not change the precision of an existing `time(p)` field, and not change a field's type to or from `time(p)`.

Writers must also meet the reader requirements.

## Removing the feature

Before removing `timeType` from the protocol, a writer must ensure that the table schema contains no `time(p)` field at any nesting depth. After the feature is removed, readers can assume that the current schema has no `time(p)` field.

## Examples

A table schema with `time(p)` fields:

```
{
  "type": "struct",
  "fields": [
    { "name": "opens_at", "type": "time(0)", "nullable": true, "metadata": {} },
    { "name": "sampled_at", "type": "time(9)", "nullable": false, "metadata": {} },
    {
      "name": "breaks",
      "type": { "type": "array", "elementType": "time(6)", "containsNull": true },
      "nullable": true,
      "metadata": {}
    }
  ]
}
```

The protocol action of a table that supports the feature:

```
{
  "protocol": {
    "minReaderVersion": 3,
    "minWriterVersion": 7,
    "readerFeatures": ["timeType"],
    "writerFeatures": ["timeType"]
  }
}
```

An `add` action for a table partitioned by `opens_at`, with statistics for `sampled_at`:

```
{
  "add": {
    "path": "opens_at=09%3A30%3A00/part-00000.parquet",
    "partitionValues": { "opens_at": "09:30:00" },
    "size": 1024,
    "modificationTime": 1512909768000,
    "dataChange": true,
    "stats": "{\"numRecords\":3,\"minValues\":{\"sampled_at\":\"08:15:00.000000001\"},\"maxValues\":{\"sampled_at\":\"23:59:59.999999999\"},\"nullCount\":{\"sampled_at\":0}}"
  }
}
```

## Changes to existing sections

> ***Add a new row to the [Primitive Types](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#primitive-types) table.***

Type Name | Description
-|-
time(p) | Time of day without a date or a time zone, from `00:00:00` to `23:59:59.999999999`, with `p` fractional-second digits where `p` is from 0 to 9. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `false`. To use this type, a table must support a feature `timeType`. See section [Time Type](#time-type) for more information.

> ***Add a new row to the [Partition Value Serialization](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization) table.***

Type | Serialization Format
-|-
time(p) | Encoded as `{hour}:{minute}:{second}` or `{hour}:{minute}:{second}.{fraction}`, where `{fraction}` is 1 to 9 digits and has no non-zero digits beyond the declared precision. For example: `09:30:00`, or `23:59:59.999999999`. To use this type, a table must support a feature `timeType`. See section [Time Type](#time-type) for more information.

> ***Add the following paragraph to the [Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics) section, after the footnote on string and timestamp columns.***

`minValues` and `maxValues` for a `time(p)` column are strings in the same format as `time(p)` [partition values](#partition-value-serialization). They are not truncated: the string holds the exact minimum or maximum value at the declared precision.

> ***Add new rows to the [Delta Data Type to Parquet Type Mappings](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-data-type-to-parquet-type-mappings) table.***

Delta Type Name | Parquet Physical Type | Parquet Logical Type
-|-|-
time(p), p from 0 to 6 | `int64` | `TIME(isAdjustedToUTC = false, units = microseconds)`
time(p), p from 7 to 9 | `int64` | `TIME(isAdjustedToUTC = false, units = nanoseconds)`

> ***In [Writer Requirements for IcebergCompatV1](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv1), add the following requirement.***

- Block adding `time(p)` with `p` greater than 6 to the table schema (and, thus, block writing it, too). Writers must not truncate values to satisfy this requirement.

> ***In [Writer Requirements for IcebergCompatV2](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2), replace the allow-list:***
>
> [`byte`, `short`, `integer`, `long`, `float`, `double`, `decimal`, `string`, `binary`, `boolean`, `timestamp`, `timestampNTZ`, `date`, `array`, `map`, `struct`]
>
> ***with:***
>
> [`byte`, `short`, `integer`, `long`, `float`, `double`, `decimal`, `string`, `binary`, `boolean`, `timestamp`, `timestampNTZ`, `date`, `time(p)` with `p` from 0 to 6, `array`, `map`, `struct`]

## Appendix changes

> ***Add a new row to the [Valid Feature Names in Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#valid-feature-names-in-table-features) table.***

Feature | Name | Readers or Writers?
-|-|-
[Time Type](#time-type) | `timeType` | Readers and writers

> ***Add `Time Type` and its subsections to the table of contents, after `Timestamp without timezone (TimestampNtz)`.***

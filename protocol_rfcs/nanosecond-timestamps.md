# timestampNanos / Nanosecond timestamp primitive types
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/6081**

Nanosecond resolution timestamps are widely supported in related formats (Arrow, Parquet) and tools (Pandas, Iceberg, etc). However, currently the protocol only supports microsecond resolution timestamps. This proposes adding two additional primitive type for nanosecond timestamps: UTC, and without timezones, corresponding to the two already existing microsecond timestamp types.

Parquet can store a nanosecond `TIMESTAMP` in two physical types: `int64`, and, since [apache/parquet-format#601](https://github.com/apache/parquet-format/pull/601), a 12-byte `fixed_len_byte_array` (written `fixed_len_byte_array(12)` below). An `int64` count of nanoseconds only covers 1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807, so it cannot hold values such as `0001-01-01 00:00:00` that the microsecond timestamp types can. The 12-byte form covers them, so this RFC allows both physical types.


--------

## Add a new feature: Nanosecond timestamps (TimestampNanos and TimestampNanosNtz)

Add a new feature:

> This feature introduces two new data types to support timestamps with nanosecond resolution. One UTC, one without a timezone corresponding to `TimestampNtz`. For example: `1970-01-01T00:00:00.123456789Z` and `1970-01-01 00:00:00.123456789`, respectively.
> The serialization method is described in Sections [Partition Value Serialization](#partition-value-serialization) and [Schema Serialization Format](#schema-serialization-format).
>
> To support this feature:
> - To have a column of `TimestampNanos` or `TimestampNanosNtz` type in a table, the table must have Reader Version 3 and Writer Version 7. A feature name `timestampNanos` must exist in the table's `readerFeatures` and `writerFeatures`.
> - The `timestampNtz` feature must also be enabled in `readerFeatures` and `writerFeatures`.
>
> Unless stated otherwise, the requirements below apply to nanosecond timestamp values in data files and change data files, in top-level columns and nested fields, and in the `partitionValues_parsed` and `stats_parsed` fields of checkpoints and sidecar files.
>
> ### Reader Requirements for Nanosecond Timestamps
>
> When the `timestampNanos` feature is supported, readers MUST:
> - Accept both Parquet physical types listed for nanosecond timestamps in [Delta Data Type to Parquet Type Mappings](#delta-data-type-to-parquet-type-mappings). The physical type can differ between files and between columns.
> - Fail, rather than return a different value, when a stored value is outside the range the reader supports. This also applies to nanosecond timestamp partition values in `add`, `remove` and `cdc` actions.
> - Use a nanosecond timestamp value in `minValues` or `maxValues` of [Per-file Statistics](#per-file-statistics) for data skipping only if they can interpret it without changing it. Otherwise they MUST ignore that statistic.
> - Use Parquet statistics or page indexes of a `fixed_len_byte_array(12)` nanosecond timestamp column only if they compare its values in the signed sort order that the Parquet specification defines for [`TIMESTAMP`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#timestamp).
>
> ### Writer Requirements for Nanosecond Timestamps
>
> When the `timestampNanos` feature is supported, writers:
> - MAY store each nanosecond timestamp column or nested field of a file as `int64` or as `fixed_len_byte_array(12)`, encoded as defined for the Parquet [`TIMESTAMP`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#timestamp) type.
> - MUST NOT store a value as `int64` if its count of nanoseconds since the epoch does not fit in a signed 64-bit integer. Such a value MUST be stored as `fixed_len_byte_array(12)`, or the write MUST fail.
> - MUST NOT write Parquet statistics or page indexes for a `fixed_len_byte_array(12)` nanosecond timestamp column unless they use the signed `TIMESTAMP` sort order.
> - MUST store nanosecond timestamps as `int64` when [IcebergCompatV1](#iceberg-compatibility-v1) is active.

## Add nanosecond timestamps to the Schema Serialization Format

Add entries for nanosecond timestamps to the Primitive Types table:

> nanosecond timestamp: Nanosecond precision timestamp elapsed since the Unix epoch, 1970-01-01 00:00:00 UTC. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `true`. To use this type, a table must support feature `timestampNanos` and `timestampNtz`.

> nanosecond timestamp without timezone: Nanosecond precision timestamp elapsed since the Unix epoch, 1970-01-01 00:00:00 UTC, in local timezone. It doesn't have the timezone information, and a value of this type can map to multiple physical time instants. It should always be displayed in the same way, regardless of the local time zone in effect. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `false`. To use this type, a table must support feature `timestampNanos` and `timestampNtz`.

## Add nanosecond timestamps to the Partition Value Serialization

Add entries for nanosecond timestamps:

> nanosecond timestamp: Timestamps should encoded as an ISO8601 formatted timestamp adjusted to UTC timestamp such as `1970-01-01T00:00:00.123456789Z`. They may also be encoded as `{year}-{month}-{day} {hour}:{minute}:{second}.{nanosecond}`, for example: `1970-01-01 00:00:00.123456789`.

> nanosecond timestamp without timezone: Encoded as `{year}-{month}-{day} {hour}:{minute}:{second}.{nanosecond}`. For example: `1970-01-01 00:00:00.123456789`.

## Add Parquet Type mapping

Add table entries for nanosecond timestamps:

Nanosecond timestamp:

> Physical type: `int64` or `fixed_len_byte_array(12)`
>
> Logical type: `TIMESTAMP(isAdjustedToUTC = true, units = nanoseconds)`

Nanosecond timestamp without timezone:

> Physical type: `int64` or `fixed_len_byte_array(12)`
>
> Logical type: `TIMESTAMP(isAdjustedToUTC = false, units = nanoseconds)`

Add these examples of `fixed_len_byte_array(12)` values below the table:

> Value | Nanoseconds since the epoch | Bytes, in file order
> -|-|-
> `0001-01-01 00:00:00` | -62135596800000000000 | `00 00 1A 3D EB 03 B2 A1 FC FF FF FF`
> `1969-12-31 23:59:59.999999999` | -1 | `FF FF FF FF FF FF FF FF FF FF FF FF`
> `1970-01-01 00:00:00.000000001` | 1 | `01 00 00 00 00 00 00 00 00 00 00 00`
> `9999-12-31 23:59:59.999999999` | 253402300799999999999 | `FF FF AE A2 FE D1 A9 BC 0D 00 00 00`
>
> The values are UTC for nanosecond timestamps and local date-times for nanosecond timestamps without timezone.

## Add entry to the Valid Feature Names in Table Features

In the appendix for Valid Feature Names, add `timestampNanos` as a valid feature for readers and writers.

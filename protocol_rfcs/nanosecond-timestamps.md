# timestampNanos / Nanosecond timestamp primitive types
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/6081**

Nanosecond resolution timestamps are widely supported in related formats (Arrow, Parquet) and tools (Pandas, Iceberg, etc). However, currently the protocol only supports microsecond resolution timestamps. This proposes adding two additional primitive types for nanosecond timestamps: `timestamp_ltz(9)` for UTC timestamps, and `timestamp_ntz(9)` for timestamps without timezones, corresponding to the two already existing microsecond timestamp types.

`timestamp_ltz(9)` and `timestamp_ntz(9)` columns are comparable, support per-column minValues and maxValues statistics, and therefore may be used as clustering or partition columns.

--------

## Add a new feature: Nanosecond timestamps (`timestamp_ltz(9)` and `timestamp_ntz(9)`)

Add a new feature:

> This feature introduces two new data types to support timestamps with nanosecond resolution. `timestamp_ltz(9)` for UTC timestamps, and `timestamp_ntz(9)` for timestamps without a timezone, corresponding to `TimestampNtz`. For example: `1970-01-01T00:00:00.123456789Z` and `1970-01-01 00:00:00.123456789`, respectively.
> The serialization method is described in Sections [Partition Value Serialization](#partition-value-serialization), [Schema Serialization Format](#schema-serialization-format),
> and [Statistics for Nanosecond Timestamp Columns](#statistics-for-nanosecond-timestamp-columns).
>
> To support this feature:
> - To have a column of `timestamp_ltz(9)` or `timestamp_ntz(9)` type in a table, the table must have Reader Version 3 and Writer Version 7. A feature name `timestampNanos` must exist in the table's `readerFeatures` and `writerFeatures`.
> - The `timestampNtz` feature must also be supported in `readerFeatures` and `writerFeatures`.

## Add a new "Statistics for Nanosecond Timestamp Columns" section under "Per-file Statistics"

> Nanosecond timestamp values (`timestamp_ltz(9)` and `timestamp_ntz(9)`) in JSON `minValues` and `maxValues` statistics are stored as an ISO8601 format serialized string representation of the timestamp,
> truncated to millisecond precision by dropping sub-millisecond digits (floored toward negative infinity), with a Z suffix for `timestamp_ltz(9)` and no timezone offset for `timestamp_ntz(9)`.
> For example, `1970-01-01T00:00:00.123Z` for a `timestamp_ltz(9)` column, and `1970-01-01T00:00:00.123` for a `timestamp_ntz(9)` column.
> Writers must use a `Z` timezone specifier rather than a numeric offset for `timestamp_ltz(9)`. Writers MAY omit trailing zeros.
> Note that this differs from partition value serialization, which serializes values with full nanosecond precision and uses a space separator instead of `T` for `timestamp_ntz(9)`.
>
> In the `add.stats_parsed` struct in a checkpoint file,
> `minValues` and `maxValues` for a `timestamp_ltz(9)` column MUST use Parquet physical type int64 with logical type `TIMESTAMP(isAdjustedToUTC = true, unit = NANOS)`.
> `minValues` and `maxValues` for a `timestamp_ntz(9)` column MUST use Parquet physical type int64 with logical type `TIMESTAMP(isAdjustedToUTC = false, unit = NANOS)`.
> The values are truncated down to millisecond precision, the same way as for JSON statistics.
>
> Because nanosecond timestamp statistics are stored truncated, readers MUST adjust the stored maximum value when computing a maximum bound on a column, as `min(maxValue + 999,999 ns, INT64_MAX)`.
>
> The minimum representable int64 nanosecond timestamp is `1677-09-21T00:12:43.145224192Z` (or `1677-09-21T00:12:43.145224192` for `timestamp_ntz(9)`).
> Truncating any `timestamp_ltz(9)` value before `1677-09-21T00:12:43.146Z` down to millisecond precision yields `1677-09-21T00:12:43.145Z`,
> which is less than the minimum int64 nanosecond value and cannot be represented as an int64. The same problem applies to `timestamp_ntz(9)`.
> When writing `add.stats_parsed` (including when converting JSON `add.stats` to `add.stats_parsed` in a checkpoint), writers MUST omit (null) any `minValues` or `maxValues` entry whose truncated value underflows int64.
> When reading JSON `add.stats`, readers MUST safely handle values that underflow int64, for example by treating them as a missing statistic.

## Update footnote 1 in "Per-file Statistics"

Change:

> [^1]: String columns are cut off at a fixed prefix length. Timestamp columns are truncated down to milliseconds.

to:

> [^1]: String columns are cut off at a fixed prefix length. All timestamp columns, regardless of their precision, are truncated down to milliseconds.

## Add nanosecond timestamps to the Schema Serialization Format

Add entries for nanosecond timestamps to the Primitive Types table:

> `timestamp_ltz(9)`: Nanosecond precision timestamp elapsed since the Unix epoch, 1970-01-01 00:00:00 UTC. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `true`. To use this type, a table must support feature `timestampNanos` and `timestampNtz`.

> `timestamp_ntz(9)`: Nanosecond precision timestamp elapsed since the Unix epoch, 1970-01-01 00:00:00, in a local timezone. It doesn't have the timezone information, and a value of this type can map to multiple physical time instants. It should always be displayed in the same way, regardless of the local time zone in effect. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `false`. To use this type, a table must support feature `timestampNanos` and `timestampNtz`.

## Add nanosecond timestamps to the Partition Value Serialization

Add entries for nanosecond timestamps:

> `timestamp_ltz(9)`: Timestamps should be encoded as an ISO8601 formatted timestamp adjusted to UTC timestamp such as `1970-01-01T00:00:00.123456789Z`. They may also be encoded as `{year}-{month}-{day} {hour}:{minute}:{second}.{nanosecond}`, for example: `1970-01-01 00:00:00.123456789`.

> `timestamp_ntz(9)`: Encoded as `{year}-{month}-{day} {hour}:{minute}:{second}.{nanosecond}`. For example: `1970-01-01 00:00:00.123456789`.

## Add Parquet Type mapping

Add table entries for nanosecond timestamps:

Nanosecond timestamp (`timestamp_ltz(9)`):

> Physical type: `int64`
>
> Logical type: `TIMESTAMP(isAdjustedToUTC = true, unit = NANOS)`

Nanosecond timestamp without timezone (`timestamp_ntz(9)`):

> Physical type: `int64`
>
> Logical type: `TIMESTAMP(isAdjustedToUTC = false, unit = NANOS)`

## Add entry to the Valid Feature Names in Table Features

In the appendix for Valid Feature Names, add `timestampNanos` as a valid feature for readers and writers.

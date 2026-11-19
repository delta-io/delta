# Vector Data Type
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/XXXX**

## Motivation

Tables store embeddings and other fixed-length numeric vectors as numeric arrays, for example `array<float>`. An array type cannot specify a length. It also cannot prohibit null elements or non-finite elements. Each engine and index that reads the column must check each value again. Other systems that read the data do not know that the array is a vector.

Parquet has a logical type for these values: [`FINITE_VECTOR`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#finite-vectors) ([apache/parquet-format#624](https://github.com/apache/parquet-format/pull/624)). The Iceberg v4 spec adds a `vector(E, D)` type that uses `FINITE_VECTOR` ([apache/iceberg#18416](https://github.com/apache/iceberg/pull/18416)). Apache Spark has a proposal for a `VECTOR` data type ([SPARK-58787](https://issues.apache.org/jira/browse/SPARK-58787)).

This RFC adds a `vector` data type to Delta. The element type and the dimension are parameters of the type. A non-null value has exactly `dimension` elements. All elements are non-null and finite. Delta stores the type as the Parquet `FINITE_VECTOR` logical type. Thus Delta, Iceberg and Parquet use the same physical layout.

## Feature summary

- Table feature name: `vectorType-dev`. The `-dev` suffix shows that the feature is experimental. The acceptance PR removes the suffix.
- Readers and writers. The reasons are:
  - A reader that does not know the feature cannot parse the `vector` type in the schema.
  - A reader that reads the column as a plain `array` does not know the vector value rules.
  - A writer that does not know these rules can write values that are not valid.
- Minimum protocol versions: reader version 3, writer version 7.
- Required features: none.
- Features that cannot be used with it: none. The column restrictions are in [Vector Data Type Compatibility with other Delta Features](#vector-data-type-compatibility-with-other-delta-features).
- Supported vs enabled: the feature has no table property. When the feature is supported, the schema can contain `vector` fields. A writer adds the feature in or before the commit that adds the first `vector` field.
- Table properties: none.

The element types are `byte`, `integer`, `long`, `float16`, `float` and `double`. The current Iceberg v4 draft has `float16`. The Iceberg community discusses an `int8` element type. Delta would map `int8` to `byte`. Readers fail on an unknown element type. Thus a later RFC can add an element type as an additive change.

## Compatibility

| Case | Outcome |
|-|-|
| Old reader, table with this feature | Fails cleanly. The protocol check rejects the table, because `readerFeatures` contains `vectorType-dev`. |
| Old writer, table with this feature | Fails cleanly. The protocol check rejects the table, because `writerFeatures` contains `vectorType-dev`. |
| New reader, table without this feature | Works. The schema contains no `vector` fields. |
| New writer, table without this feature | Works. The writer adds the feature in or before the commit that adds the first `vector` field. |
| Existing table that enables the feature (mix of old and new files) | Works. Older data files do not contain the new `vector` column. Readers return null for the missing column, as for all missing columns (see Consistency Between Table Metadata and Data Files). |
| Checkpoint writer that doesn't know the feature | Fails cleanly. The protocol check rejects the writer. The checkpoint schema does not change. In `stats_parsed`, a `vector` column has only `nullCount`. |

## Interactions with other features

| Feature | Interaction |
|-|-|
| Column mapping | A vector is one column. Its field gets a physical name and a column id. The Parquet `list` and `element` nodes get no physical name, column id, `field_id` or `delta.columnMapping.nested.ids` entry. Iceberg v4 has the same rule. See [Column Mapping for Vector Columns](#column-mapping-for-vector-columns). |
| Deletion vectors | None. Deletion vectors select rows. They do not depend on column types. |
| Checkpoints (classic, multi-part, V2, sidecars) | None. The schema is a string in `metaData`. In `stats_parsed`, a `vector` column has a `long` `nullCount` and no `minValues` or `maxValues`. |
| Log compaction | None. The RFC adds no actions or fields. |
| Metadata cleanup and VACUUM | None. Data files store vector values as they store other columns. |
| Version checksum (`.crc`) | None. The RFC adds no fields. |
| Action reconciliation | None. The RFC adds no actions. |
| Row tracking | None. Row IDs and row commit versions do not depend on column types. |
| Change data feed | Supported. Change data files use the same Parquet mapping as data files. Their values must be valid vector values. |
| Domain metadata | None. |
| In-commit timestamps | None. |
| Type widening | Not supported. Writers cannot change a type to or from `vector`. This includes a change of `elementType` or `dimension`. A change from `void` to `vector` is permitted, as for all types (see [Void Type](#void-type)). Iceberg v4 permits some element promotions, for example `float` to `double`. A later RFC can add them through Type Widening. |
| Generated columns, CHECK constraints, invariants, default columns, identity columns | A generated column expression or a CHECK constraint can use a `vector` column. A generated column can have the `vector` type. Generated values must be valid vector values. A `vector` column can only have a null default. A `vector` column cannot be an identity column. |
| Clustering and partitioning | Not supported. Delta defines no order and no partition value serialization for vectors. Thus a `vector` column cannot be a partition column or a clustering column. A partitioned or clustered table can have `vector` data columns. |
| Statistics and data skipping | `nullCount` counts null vectors. There are no `minValues` or `maxValues`. Writers do not derive vector statistics from the Parquet `element` column. That column has `dimension` values for each row. See [Statistics for Vector Columns](#statistics-for-vector-columns). |
| IcebergCompatV1/V2/V3, Iceberg writer compat | Not supported. The type allow-lists of IcebergCompatV2, IcebergCompatV3 and IcebergWriterCompatV1 do not contain `vector`. IcebergCompatV1 has no type allow-list. Thus this RFC adds a writer requirement: no `vector` field when IcebergCompatV1 or IcebergCompatV2 is active. The type exists only in Iceberg v4. A later compatibility feature can add it. The Iceberg type for `{"type": "vector", "elementType": "float", "dimension": 768}` is `vector(float, 768)`. The current Iceberg v4 draft has no type for `byte`. A later compatibility feature must reject `byte` vectors, unless Iceberg adds `int8`. |
| Iceberg V4 metadata (proposed RFC) | A `vector` column is a leaf for `content_stats`. `value_count` and `null_value_count` count vectors. There are no bounds. The Iceberg v4 spec has the same rule. |
| Catalog-managed tables | None. |
| Collations, variant, timestamp without timezone, other types | Vector elements are numeric only. A vector cannot contain a vector, a `variant`, a `string` or another non-numeric type. A vector cannot be a map key. A vector can be a struct field, an array element or a map value. In this RFC, `float16` is only a vector element type. The [Float16 RFC](https://github.com/delta-io/delta/pull/6557) proposes a `float16` primitive type. If that RFC is accepted, the two types must have the same semantics. |

## Concurrency

No new conflicts. A change that adds a `vector` column is a schema change. It conflicts as other schema changes do.

## Alternatives considered

- **An `array` with column metadata for the dimension.** Readers and writers that ignore the metadata can accept values with an incorrect length or with null elements. A safe design still needs a reader-writer table feature. Also, this design does not map to the Parquet and Iceberg vector types.
- **A physical element type that the writer selects for each data file.** For example, a writer stores `float` elements as `FLOAT16` when the values fit. A reader then knows the element width only when it opens the file. Two conforming writers can write one column with different widths. In this RFC, the `elementType` in the schema sets the physical type. Iceberg v4 has the same rule.
- **Element type promotion**, for example `byte` to `integer` or `float` to `double`. This RFC does not include it, to keep the first version small. A later RFC can add it through Type Widening.
- **Only `integer`, `long`, `float` and `double`.** Embedding workloads often use `float16` and `byte`. The Iceberg v4 draft has `float16`. The Iceberg community discusses `int8`. With both types now, Delta does not need a second change to the type later.
- **Per-element `minValues` and `maxValues`.** They do not help data skipping on vectors. They are also large.

## Open questions

1. The Iceberg v4 element type list is not final. The draft has `float16` but not `int8`. If Iceberg v4 does not add `int8`, or removes `float16`, does Delta keep `byte` and `float16`?
2. Does a later element type need its own table feature? Or is it sufficient that readers fail on an unknown `elementType`?
3. Iceberg v4 defines a lexicographic sort order for vectors. This RFC defines no order. If a use case occurs, for example clustering, does Delta add the Iceberg order?
4. Must the Iceberg V4 metadata RFC also state the `content_stats` rules for vectors?
5. The reader checks need a Parquet library that reads the `FINITE_VECTOR` annotation and `num_elements`. Older libraries see only the ConvertedType `LIST`. Thus they cannot do the reader checks. Must acceptance of this RFC wait until the Parquet reference implementations support the annotation?

--------

> ***New Section after the [Variant Shredding](#variant-shredding) section***

# Vector Data Type

This feature adds the `vector` data type. A `vector` value is a fixed-length sequence of numeric elements, for example an embedding. The element type and the dimension are parameters of the type. The dimension is the number of elements. Thus all values of one `vector` type have the same shape.

The `vector` data type is the Delta mapping of the Parquet [`FINITE_VECTOR` logical type](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#finite-vectors). [Schema Serialization Format](#schema-serialization-format) gives the schema serialization. [Vector data in Parquet](#vector-data-in-parquet) gives the physical layout.

In this section, a `vector` field is a struct field, an array element or a map value of type `vector`.

## Vector Data Type Enablement

To support this feature:
- The table must be on Reader Version 3 and Writer Version 7.
- The feature `vectorType-dev` must exist in the table `protocol`'s `readerFeatures` and `writerFeatures`.

A table MUST support this feature if its schema contains a `vector` field at any nesting level. A writer MAY add the feature in the commit that adds the first `vector` field. The feature has no table property. When the feature is supported, the schema can contain `vector` fields.

## Vector Values

A `vector` type has two parameters: `elementType` and `dimension`. A non-null value of a `vector` type is a valid vector value only if:
- it has exactly `dimension` elements;
- it has no null elements;
- it has only finite elements, if the `elementType` is `float16`, `float` or `double`. NaN, positive infinity and negative infinity are not finite.

A `vector` field can be null only if its type permits null:
- `nullable` for a struct field;
- `containsNull` for an array element;
- `valueContainsNull` for a map value.

Two non-null values of the same `vector` type are equal if their elements are equal pairwise, in order.

The element types are:

elementType | Element values
-|-
`byte` | 1-byte signed integer. Range: -128 to 127
`integer` | 4-byte signed integer. Range: -2147483648 to 2147483647
`long` | 8-byte signed integer. Range: -9223372036854775808 to 9223372036854775807
`float16` | 2-byte half-precision (IEEE 754 binary16) floating-point number
`float` | 4-byte single-precision floating-point number
`double` | 8-byte double-precision floating-point number

`float16` is valid only as the `elementType` of a `vector`.

The `vector` type MUST NOT be the key type of a map. The `elementType` MUST be a type from the table above. Thus a `vector` cannot contain a `vector` or a non-numeric type.

## Vector data in Parquet

A `vector` field is stored as a group with the Parquet `FINITE_VECTOR` logical type, as the [Parquet specification](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#finite-vectors) defines. The group has these properties:
- `num_elements` is equal to `dimension`.
- The ConvertedType is `LIST`.
- The group has the canonical 3-level structure. It contains a `repeated group list`. The `list` group contains one `required` field with the name `element`.
- If the `vector` field can be null, the group MUST be `optional`.
- If the `vector` field cannot be null, the group MAY be `required` or `optional`. Readers MUST accept the two repetitions.
- The `element` field has the Parquet type for the `elementType`, from this table:

elementType | Parquet physical type | Parquet logical type
-|-|-
`byte` | `int32` | `INT(bitwidth = 8, signed = true)`
`integer` | `int32` | none, or `INT(bitwidth = 32, signed = true)`
`long` | `int64` | none, or `INT(bitwidth = 64, signed = true)`
`float16` | `fixed_len_byte_array(2)` | `FLOAT16`
`float` | `float` | none
`double` | `double` | none

This example shows a nullable `vector` field `embedding` with `elementType` `float` and `dimension` 768:

```
optional group embedding (FINITE_VECTOR(768)) {
  repeated group list {
    required float element;
  }
}
```

## Column Mapping for Vector Columns

For [Column Mapping](#column-mapping), a `vector` field is one column. The `vector` field gets a physical name and a column id, as other columns do. Its Parquet group has that physical name and that `field_id`. The `list` and `element` nodes in the group are not fields of the Delta schema. Thus:
- They have no physical name. Their names are always `list` and `element`.
- They have no column id. They do not increase `delta.columnMapping.maxColumnId`.
- They have no Parquet `field_id`.
- They have no entries in `delta.columnMapping.nested.ids`.

A [field path](#field-path) ends at a `vector` field. It has no component for the `list` or `element` nodes.

## Reader Requirements for Vector Data Type

When the `vector` type is supported (the `readerFeatures` field of a table's `protocol` action contains `vectorType-dev`), readers:
- MUST recognize the `vector` data type in a Delta schema.
- MUST fail if a `vector` in the table schema has an `elementType` that is not in the [element type table](#vector-values).
- MUST fail to read a data file or change data file with a `vector` field column that:
  - is not a group with the `FINITE_VECTOR` logical type, for example a plain `LIST`; or
  - has a `num_elements` that is not equal to `dimension`; or
  - has an `element` field with a Parquet type that is not correct for the `elementType` (see [Vector data in Parquet](#vector-data-in-parquet)).
- MAY assume that all values are valid vector values.
- MUST ignore `minValues` and `maxValues` for a `vector` column, if they are present.
- MUST return each value to the engine in one of these forms:
  - [Recommended] A `vector` with the `elementType` and `dimension` of the table schema.
  - [Alternate] An `array` of the `elementType`, with `containsNull` set to `false`. Use this form if the engine does not support the `vector` type.
- MAY return `float16` elements as `float` values, if the reader does not support `float16`. This conversion does not change values.
- MAY refuse to read a table with a `dimension` that is larger than the reader supports.

## Writer Requirements for Vector Data Type

When the `vector` type is supported (the `writerFeatures` field of a table's `protocol` action contains `vectorType-dev`), writers:
- MUST write each `vector` field of a data file or change data file as [Vector data in Parquet](#vector-data-in-parquet) specifies.
- MUST write each element value without a change.
- MUST write only valid vector values.
- MUST fail the write if a value is not a valid vector value.
- MUST NOT write null in place of a value that is not valid.
- MUST follow [Column Mapping for Vector Columns](#column-mapping-for-vector-columns) if Column Mapping is enabled.
- MUST follow [Statistics for Vector Columns](#statistics-for-vector-columns) if they write statistics.
- MUST NOT use a `vector` column as a partition column or as a clustering column.
- MUST NOT use a `vector` as the key type of a map.
- MUST NOT change the type of a field to or from `vector`, except from `void` to `vector` (see [Void Type](#void-type)).
- MUST NOT change the `elementType` or the `dimension` of a `vector` field.
- MUST NOT set a non-null default value for a `vector` column (see [Default Columns](#default-columns)).
- MUST NOT define a `vector` column as an identity column.
- MUST NOT add a `vector` field to a table on which [IcebergCompatV1](#iceberg-compatibility-v1) or [IcebergCompatV2](#iceberg-compatibility-v2) is active.

## Vector Data Type Compatibility with other Delta Features

Feature | Support for Vector Data Type
-|-
Partition Columns | **Supported:** A partitioned table can have `vector` data columns. <br/> **Unsupported:** A `vector` column cannot be a partition column. Delta defines no partition value serialization for `vector`.
Clustered Tables | **Supported:** A clustered table can have `vector` data columns that are not clustering columns. <br/> **Unsupported:** A `vector` column cannot be a clustering column. Delta defines no order for `vector`.
Delta Column Statistics | **Supported:** `nullCount`. <br/> **Unsupported:** `minValues` and `maxValues`. See [Statistics for Vector Columns](#statistics-for-vector-columns).
Generated Columns | **Supported:** A generated column expression can use a `vector` column. A generated column can have the `vector` type.
Delta CHECK Constraints | **Supported:** A CHECK constraint expression can use a `vector` column.
Default Column Values | A `vector` column must default to null.
Identity Columns | **Unsupported:** A `vector` column cannot be an identity column.
Change Data Feed | **Supported:** A table with `vector` columns can enable the Delta Change Data Feed.
Type Widening | **Unsupported:** No type change to or from `vector`. This includes a change of `elementType` or `dimension`.
Iceberg Compatibility | **Unsupported:** Writers cannot add a `vector` field when IcebergCompatV1 or IcebergCompatV2 is active.
Map Keys | **Unsupported:** A `vector` cannot be the key type of a map. It can be an array element type or a map value type.

## Removing the Vector Data Type Feature

A writer MAY remove `vectorType-dev` from the table `protocol` only if the table schema contains no `vector` field.

After the removal, readers of later table versions do not need to support the `vector` type. Data files can contain old vector columns that are not in the schema. An example is a column dropped with Column Mapping enabled. Readers do not read these columns. Table versions before the removal still have the feature in their `protocol`. To read these versions, for example with time travel, a reader must support the feature.

## Examples of Vector Data Type

This schema has a nullable `vector` column `embedding` and an array of `float16` vectors, `chunks`:

```json
{
  "type" : "struct",
  "fields" : [ {
    "name" : "id",
    "type" : "long",
    "nullable" : false,
    "metadata" : { }
  }, {
    "name" : "embedding",
    "type" : {
      "type" : "vector",
      "elementType" : "float",
      "dimension" : 768
    },
    "nullable" : true,
    "metadata" : { }
  }, {
    "name" : "chunks",
    "type" : {
      "type" : "array",
      "elementType" : {
        "type" : "vector",
        "elementType" : "float16",
        "dimension" : 384
      },
      "containsNull" : false
    },
    "nullable" : true,
    "metadata" : { }
  } ]
}
```

The `protocol` action of this table:

```json
{
  "protocol" : {
    "minReaderVersion" : 3,
    "minWriterVersion" : 7,
    "readerFeatures" : [ "vectorType-dev" ],
    "writerFeatures" : [ "vectorType-dev" ]
  }
}
```

The Parquet schema of a data file of this table, with Column Mapping disabled:

```
message table {
  required int64 id;
  optional group embedding (FINITE_VECTOR(768)) {
    repeated group list {
      required float element;
    }
  }
  optional group chunks (LIST) {
    repeated group list {
      required group element (FINITE_VECTOR(384)) {
        repeated group list {
          required fixed_len_byte_array(2) element (FLOAT16);
        }
      }
    }
  }
}
```

With Column Mapping enabled, the `embedding` field has a column id and a physical name:

```json
{
  "name" : "embedding",
  "type" : {
    "type" : "vector",
    "elementType" : "float",
    "dimension" : 768
  },
  "nullable" : true,
  "metadata" : {
    "delta.columnMapping.id" : 2,
    "delta.columnMapping.physicalName" : "col-6c1a9f3e-2b7d-4e0a-9d51-0f3b8a7c4e21"
  }
}
```

In data files, the group for `embedding` has the name `col-6c1a9f3e-2b7d-4e0a-9d51-0f3b8a7c4e21` and `field_id` 2. Its `list` and `element` nodes keep their names. They have no `field_id`.

These are the statistics of a data file with 3 rows. One row has a null `embedding`:

```json
{
  "numRecords" : 3,
  "minValues" : { "id" : 1 },
  "maxValues" : { "id" : 3 },
  "nullCount" : { "id" : 0, "embedding" : 1 }
}
```

These values are not valid for `embedding` (`elementType` `float`, `dimension` 768):
- a value with 767 or 769 elements;
- a value with a null element;
- a value with a NaN element.

## Changes to existing sections

> ***New Sub-Section after the [Variant Type](#variant-type) sub-section within the [Schema Serialization Format](#schema-serialization-format) section***

### Vector Type

A vector contains a fixed number of numeric elements. Its JSON encoding is an object with these fields:

Field Name | Description
-|-
type | Always the string "vector"
elementType | The element type. One of the strings `byte`, `integer`, `long`, `float16`, `float` or `double`. See [Vector Data Type](#vector-data-type).
dimension | The number of elements in each non-null value. An integer JSON number. Range: 1 to 2147483647

To use this type, a table must support the feature `vectorType-dev`.

> ***Change the `type` row of the [Struct Field](#struct-field) table***

Current text:

> type| String containing the name of a primitive type, a struct definition, an array definition or a map definition

New text:

> type| String containing the name of a primitive type, a struct definition, an array definition, a map definition or a vector definition

> ***Change the `elementType` row of the [Array Type](#array-type) table***

Current text:

> elementType| The type of element stored in this array, represented as a string containing the name of a primitive type, a struct definition, an array definition or a map definition

New text:

> elementType| The type of element stored in this array, represented as a string containing the name of a primitive type, a struct definition, an array definition, a map definition or a vector definition

> ***Change the `valueType` row of the [Map Type](#map-type) table. The new text also corrects "key" to "value" (editorial).***

Current text:

> valueType| The type of element used for the key of this map, represented as a string containing the name of a primitive type, a struct definition, an array definition or a map definition

New text:

> valueType| The type of element used for the value of this map, represented as a string containing the name of a primitive type, a struct definition, an array definition, a map definition or a vector definition

> ***Change the last item of "When enabled" in the [Default Columns](#default-columns) section***

Current text:

> - All columns of `variant` type must default to null.

New text:

> - All columns of `variant` and `vector` type must default to null.

> ***Add a row to the [Delta Data Type to Parquet Type Mappings](#delta-data-type-to-parquet-type-mappings) table***

> vector| `3-level` representation. The `elementType` sets the `element` type. See [Vector data in Parquet](#vector-data-in-parquet) | `FINITE_VECTOR(num_elements = dimension)`

> ***New Sub-Section after the [Statistics for Variant Columns](#statistics-for-variant-columns) sub-section within the [Per-file Statistics](#per-file-statistics) section***

### Statistics for Vector Columns

- The `nullCount` stat for a `vector` column is a LONG. It counts the rows in which the vector is null. It does not count elements.
- Writers MUST NOT write `minValues` or `maxValues` stats for a `vector` column.
- Writers MUST NOT derive a stat for a `vector` column from the Parquet statistics of its `element` column. The `element` column has `dimension` values for each non-null vector.

## Appendix changes

> ***Add a row to the [Valid Feature Names in Table Features](#valid-feature-names-in-table-features) table***

> [Vector Data Type](#vector-data-type) | `vectorType-dev` | Readers and writers

> ***Add table of contents entries***

> - [Vector Data Type](#vector-data-type)
>   - [Vector Data Type Enablement](#vector-data-type-enablement)
>   - [Vector Values](#vector-values)
>   - [Vector data in Parquet](#vector-data-in-parquet)
>   - [Column Mapping for Vector Columns](#column-mapping-for-vector-columns)
>   - [Reader Requirements for Vector Data Type](#reader-requirements-for-vector-data-type)
>   - [Writer Requirements for Vector Data Type](#writer-requirements-for-vector-data-type)
>   - [Vector Data Type Compatibility with other Delta Features](#vector-data-type-compatibility-with-other-delta-features)
>   - [Removing the Vector Data Type Feature](#removing-the-vector-data-type-feature)
>   - [Examples of Vector Data Type](#examples-of-vector-data-type)

> - [Vector Type](#vector-type) under [Schema Serialization Format](#schema-serialization-format)
> - [Statistics for Vector Columns](#statistics-for-vector-columns) under [Per-file Statistics](#per-file-statistics)

No new table properties.

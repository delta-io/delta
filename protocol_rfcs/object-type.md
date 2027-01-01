# Object Type
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/8652**

## Motivation

An object is an ordered list of named attributes, like a struct. The two differ in whether the names have to match. Both are matched position by position. For a struct, an engine may ignore the names of the fields. For an object, the names must also be the same at each position. For example, writing a value with the fields `b, a` to a column with the fields `a, b` swaps the values without an error if the column is a struct. If it is an object, the engine rejects the write, although both sides have the same names.

The Delta schema can't express this difference. An engine that has an object type can only store such a column as a struct, and loses the type when it reads the table again.

## Feature summary

- Table feature name: `objectType-dev`
- Readers and writers, or writers only: Writers only. An object is stored as a struct with the same fields. The new information is one key in the metadata of a field, and it does not affect how data files, statistics, partition values or deletion vectors are read. A reader that ignores the key returns the same rows with the same values, and only shows the column as a struct. Filters on attributes and data skipping give the same results too. What can differ is a query that converts or compares the whole column: with a struct, an engine may ignore the names of the fields. This is how the engine treats any struct, and the reason to use an object. See also [Open questions](#open-questions). Writers need the feature because a writer that doesn't know it could ignore the names of the attributes, or change the type of a column and leave a marker that doesn't fit.
- Minimum protocol versions: writer version 7. There is no requirement for the reader version.
- Required features: None.
- Features it can't be used with: None.
- Supported vs enabled: There is no table property. The feature is active when it is supported.
- Table properties: None.

## Compatibility

| Case | Outcome |
|-|-|
| Old reader, table with this feature | Scans, filters on attributes, data skipping, time travel and change data feed return the same values. Objects are shown as structs, so a query that converts or compares a whole object can ignore the names of its attributes. |
| Old writer, table with this feature | Fails cleanly: `objectType-dev` is in `writerFeatures`. |
| New reader, table without this feature | Works correctly. Markers are ignored if the feature isn't supported, so every struct is a struct. |
| New writer, table without this feature | Works correctly. The writer adds the feature before it writes an object to the schema. |
| Existing table that enables the feature (mix of old and new files) | Works correctly. Old and new data files have the same layout. |
| Checkpoint writer that doesn't know the feature | Can't write to the table. The marker is part of `schemaString`, which checkpoints store unchanged. |

## Interactions with other features

| Feature | Interaction |
|-|-|
| Column mapping | None for the marker, because its paths contain no logical or physical names. The attributes of an object get physical names and ids like the fields of a struct. |
| Deletion vectors | None, because rows are not affected. |
| Checkpoints (classic, multi-part, V2, sidecars) | None, because the marker is inside `schemaString`. |
| Log compaction | None, for the same reason. |
| Metadata cleanup and VACUUM | None, because there are no new files. |
| Version checksum (`.crc`) | None, because there are no new fields. |
| Action reconciliation | None, because there are no new actions. |
| Row tracking | None, because rows are not affected. |
| Change data feed | Change data files store an object as a struct, like data files. If a struct becomes an object within the range of a read, or the reverse, all rows have the type from the schema that the reader uses. See [Reader Requirements](#reader-requirements-for-object-type). |
| Domain metadata | None, because the feature doesn't use it. |
| In-commit timestamps | None. |
| Type widening | The attributes of an object can be widened like the fields of a struct. `delta.typeChanges` is separate from the marker. |
| Generated columns, CHECK constraints, invariants, default columns, identity columns | Allowed where they are allowed for a struct. An expression that creates an object can only be evaluated by an engine that has the type. Such an engine also has to support the feature to write to the table. |
| Clustering and partitioning | An object can't be a partition column or a clustering column, like a struct. An attribute can be a clustering column where a field of a struct can. |
| Statistics and data skipping | Statistics are collected per attribute, like for a struct. |
| IcebergCompatV1/V2/V3, Iceberg writer compat | An object is a struct in Iceberg metadata. Iceberg readers don't see that it is an object. |
| Iceberg v4 metadata (AMT) | None for the marker. Content statistics use the column mapping ids of the attributes, like for the fields of a struct. |
| Catalog-managed tables | None, because commits work the same way. |
| Collations, variant, timestamp without timezone, other types | Attributes can have any type that a field of a struct can have. A field can have both `__COLLATIONS` and `__OBJECTS`. |

## Concurrency

There are no new conflicts. The marker only changes together with the schema, in a `metaData` action.

## Alternatives considered

- **A new type name in the schema, `"type": "object"`.** Readers that don't know it could not read the table at all, not even the other columns. This would need a feature for readers and writers, although the data files are the same as for a struct.
- **An annotation without a table feature.** An old writer could then insert a value whose attributes have other names, or the same names in another order. It could also change a field to another type and keep the marker, which would then be invalid.
- **One marker on the top-level column, with the names of all fields on the path.** Renaming or dropping a nested field would have to update the marker. With a marker on the nearest field, each field carries its own information.
- **A map such as `__COLLATIONS`.** There is no value to store for a path, so an array is enough.

## Open questions

- Is a feature for writers only enough? A reader that doesn't know the feature returns the same values, but a query that converts or compares an object whose attribute names don't match can succeed there, while an engine with an object type rejects it. A feature for readers and writers would prevent this, but such readers could then not read the table at all.
- Should a client that supports the feature fail if a marker is invalid, or read the column as a struct? This text requires it to fail. Reading it as a struct would allow writes that ignore the names.
- The key `__OBJECTS` follows `__COLLATIONS`. Should it have the `delta.` prefix instead? Apache Spark already uses the key without a prefix in its own catalog and files.
- Delta clients that don't have this feature already keep field metadata that they don't know. An engine with an object type can therefore have written `__OBJECTS` to a table that doesn't support the feature. This text requires readers to ignore it there. Alternatively, readers could be allowed to use it, and the next writer that changes the schema would add the feature.
- This text requires a writer to fail if a value has the right attributes in another order, unless the query converts it explicitly. Should a writer be allowed to reorder them by name instead? The stored values would be correct too, but engines would then accept different writes.

--------

> ***Add a new section after the [Variant Shredding](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#variant-shredding) section.***

# Object Type

An object is an ordered list of named attributes. It is stored as a [struct](#struct-type) with the attributes as its fields. A marker in the [column metadata](#column-metadata) shows which structs in the table schema are objects.

The names and the order of the attributes are part of the type: an object with the attributes `a, b` and an object with the attributes `b, a` have different types. When a struct value is written to a struct column, an engine may ignore the names of the fields and match them only by position. When an object value is written to an object column, the attributes at each position must also have the same name.

## Enablement

To support this feature:
- The table must be on Writer Version 7.
- The feature `objectType` must exist in the table `protocol`'s `writerFeatures`.

There is no table property for this feature. It is active when it is supported.

A writer that adds an object to the schema of a table MUST add the feature in the same commit or in an earlier one.

The schema of a table that doesn't support the feature can have `__OBJECTS` keys, because writers keep metadata that they don't know. They have no meaning until the feature is added. A writer that adds the feature MUST therefore remove each path that doesn't lead to a struct that is meant to be an object, so that all values of `__OBJECTS` follow the rules in [Schema](#schema) after the commit.

## Schema

The metadata of a [struct field](#struct-field) can have this key:

Field Name | Data Type | Description | optional/required
-|-|-|-
`__OBJECTS` | Array of strings | The paths of the objects in the type of this field, as defined below. | optional. If it is missing, no struct that the field's paths can reach is an object.

A path leads from the field to a struct in the type of the field:
- The empty string is the type of the field itself.
- Otherwise a path has one or more of the segments `element` (the element type of an array), `key` and `value` (the key type and the value type of a map), separated by dots. For example, `value.element` is the element type of an array that is the value type of a map.

A path never leads into the fields of a struct. An object inside another struct or object is listed in the metadata of the nested field that contains it.

The array MUST NOT be empty, and MUST NOT contain a path twice. Each path MUST lead to a struct. The order of the paths has no meaning.

The names of the attributes of an object MUST NOT be empty.

## Reader Requirements for Object Type

When the feature is supported, readers that have an object type:
- SHOULD return each struct that `__OBJECTS` lists as an object with the same attributes.
- MUST fail if a value of `__OBJECTS` violates the rules in [Schema](#schema).

All other readers read the columns as structs. The data files, statistics and partition values of a table don't depend on `__OBJECTS`.

A change data feed or a stream can cover versions in which a struct is an object and versions in which it is not. The values are stored in the same way, so readers can use one schema for all these versions. The `__OBJECTS` keys of this schema decide the type of all returned values, including the pre-images and post-images of a commit that changes `__OBJECTS`. A reader that can't change its output type, such as a running stream, MAY fail at a commit that changes `__OBJECTS`, and continue from there with the new schema after a restart.

When the feature is not supported, readers MUST ignore `__OBJECTS`.

## Writer Requirements for Object Type

When the feature is supported, writers:
- MUST write a value to an object only if both have the same number of attributes, and the attributes at each position have the same name. Names are compared like column names. Otherwise writers MUST fail, also if the names are the same but their order is different. This rule applies to the value after any explicit conversion in the user's query.
- MUST store an object in data files and change data files as a struct with the same fields.
- MUST keep `__OBJECTS` in the metadata of a field when they change the table schema, including when they rename or move the field, or when they clone or restore the table.
- MUST update `__OBJECTS` when they change the type of a field such that a path doesn't lead to the same object any more. They MUST remove the key if no path is left.
- MAY change a struct to an object, or an object to a struct, by changing only `__OBJECTS`. Data files don't have to be rewritten.

When the feature is not supported, writers that know it MUST NOT add `__OBJECTS` to the table schema without also adding the feature. They MAY remove `__OBJECTS` keys that are already there.

## Removing the feature

Before a writer removes `objectType` from the `protocol`, it MUST remove `__OBJECTS` from the metadata of all fields in the table schema. The objects become structs. Data files don't have to be rewritten. Afterwards, readers can assume that the current schema has no objects. Earlier versions of the table keep their own `protocol` and schema, so time travel is not affected.

## Examples

In this schema, `address` is an object, `orders` is an array of objects, and each order has an attribute `prices` that is a map with objects as values:

```
|-- address: object
|    |-- street: string
|    |-- city: string
|-- orders: array
|    |-- element: object
|    |    |-- id: long
|    |    |-- prices: map
|    |    |    |-- key: string
|    |    |    |-- value: object
|    |    |    |    |-- amount: double
```

The JSON-encoded table schema:

```json
{
  "type": "struct",
  "fields": [
    {
      "name": "address",
      "type": {
        "type": "struct",
        "fields": [
          { "name": "street", "type": "string", "nullable": true, "metadata": {} },
          { "name": "city", "type": "string", "nullable": true, "metadata": {} }
        ]
      },
      "nullable": true,
      "metadata": { "__OBJECTS": [""] }
    },
    {
      "name": "orders",
      "type": {
        "type": "array",
        "elementType": {
          "type": "struct",
          "fields": [
            { "name": "id", "type": "long", "nullable": true, "metadata": {} },
            {
              "name": "prices",
              "type": {
                "type": "map",
                "keyType": "string",
                "valueType": {
                  "type": "struct",
                  "fields": [
                    { "name": "amount", "type": "double", "nullable": true, "metadata": {} }
                  ]
                },
                "valueContainsNull": true
              },
              "nullable": true,
              "metadata": { "__OBJECTS": ["value"] }
            }
          ]
        },
        "containsNull": true
      },
      "nullable": true,
      "metadata": { "__OBJECTS": ["element"] }
    }
  ]
}
```

Invalid values of `__OBJECTS`:

Type of the field | `__OBJECTS` | Why it is invalid
-|-|-
array of string | `["element"]` | The path leads to a string, not to a struct.
array of struct | `[""]` | The path leads to an array, not to a struct.
struct | `[]` | The array is empty.
struct with a struct field `n` | `["", "n"]` | `n` is not a valid segment. The metadata of `n` has to list the object.

## Changes to existing sections

> ***Add a row to the table in [Column Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-metadata).***

Field Name | Description
-|-
__OBJECTS | Array of strings that shows which structs in the type of this field are objects. See [Object Type](#object-type) for details.

## Appendix changes

> ***Add a row to the table in [Valid Feature Names in Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#valid-feature-names-in-table-features).***

Feature | Name | Readers or Writers?
-|-|-
[Object Type](#object-type) | `objectType` | Writers only

> ***Add to the table of contents, after the entries for Variant Shredding.***

- [Object Type](#object-type)
  - [Enablement](#enablement)
  - [Schema](#schema)
  - [Reader Requirements for Object Type](#reader-requirements-for-object-type)
  - [Writer Requirements for Object Type](#writer-requirements-for-object-type)
  - [Removing the feature](#removing-the-feature)
  - [Examples](#examples)

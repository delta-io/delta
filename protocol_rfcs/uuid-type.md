# uuidType-dev / UUID primitive type

**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/8451**

Status: Draft for community review; not an accepted Delta protocol.

Everything above the separator provides reviewer context. Everything below it proposes protocol
text. Proposed decisions remain subject to community review.

## Motivation

UUIDs are 128-bit identifiers typically written as 36-character strings. Delta has no native UUID
type, so users must store them as STRING or manually encode them as BINARY.

Without additional constraints, a STRING column accepts values such as `not-a-uuid` without error.
It also keeps these spellings as distinct values under ordinary case-sensitive string comparison,
even though they represent the same UUID:

```text
00112233-4455-6677-8899-aabbccddeeff
00112233-4455-6677-8899-AABBCCDDEEFF
00112233445566778899aabbccddeeff
```

For example, a join on STRING columns would not match the first spelling to the compact third
spelling. Applications must validate and normalize the text themselves.

STRING also makes engines process 36-character canonical strings instead of 16-byte identifiers.
BINARY is compact, but loses the information that the bytes represent a UUID, requiring
applications to agree on encoding and conversion rules.

A native UUID type would provide validated conversion, consistent comparison and a shared storage
representation, while enabling faster, more memory-efficient joins, grouping and sorting.

Parquet, Arrow and Iceberg already define UUID representations. Related Apache Spark proposal:

- [SPARK-62609](https://issues.apache.org/jira/browse/SPARK-62609)
- [Spark DISCUSS thread](https://lists.apache.org/thread/scnn86902m0hqmx4nb53b6ymjwsq5sm1)

## Feature summary

- Table feature name: proposed `uuidType-dev`; final name proposed `uuidType` upon acceptance.
- Readers and writers: both, because older clients cannot interpret the schema or UUID bounds.
- Minimum protocol versions: reader 3, writer 7.
- Required features: none beyond the table-feature protocol; existing feature dependencies remain.
- Incompatible features: no new incompatibility proposed. Iceberg compatibility requires the
  allow-list and mapping changes described below; existing mode-specific restrictions remain.
- Supported vs enabled: presence in both feature lists activates the protocol contract. A schema
  containing UUID requires support. Support does not require the schema to contain UUID.
- Table properties: no new persistent `delta.` property proposed. Engine preview flags and
  generic feature-enablement APIs are not new protocol properties.

## Compatibility

| Case | Proposed outcome |
|---|---|
| Old reader, table with this feature | Reject through the protocol check, even for a projection excluding UUID. |
| Old writer, table with this feature | Reject through the protocol check. |
| New reader, table without this feature | Existing behavior; do not infer UUID from STRING/BINARY contents. |
| New writer, table without this feature | Existing behavior; add feature support atomically before committing a UUID schema. |
| Existing table enables the feature | Existing columns are unchanged. Newly added UUID fields are null in older files under ordinary missing-column rules. |
| Checkpoint writer that does not know the feature | Reject checkpoint creation for that snapshot; no metadata-only bypass. |

## Interactions with other features

| Feature | Proposed interaction |
|---|---|
| Column mapping | Preserve column IDs and physical names; resolve UUID data, partitions and statistics through existing mapping rules. |
| Deletion vectors | UUID does not change row positions. Bounds and null counts retain existing tight/wide semantics. |
| Checkpoints: classic, multi-part, V2, sidecars | Preserve feature lists, schema and raw statistics. Native parsed UUID fields use standard Parquet UUID. Existing checkpoint-format restrictions remain. |
| Log compaction | Preserve actions and UUID metadata without recoding values. |
| Metadata cleanup and VACUUM | Existing retention/reachability rules; UUID introduces no side files. |
| Version checksum (`.crc`) | Preserve UUID schema and protocol metadata in existing checksum structures; no new checksum field or algorithm. |
| Action reconciliation | Existing file identity and reconciliation rules; UUID is not an action key. |
| Row tracking | UUID user columns are unrelated to row IDs; preserve existing tracking requirements. |
| Change data feed | UUID fields in CDC files use the same schema and encoding; never lower them to STRING. |
| Domain metadata | No new domain proposed. |
| In-commit timestamps | No interaction; UUID timestamp bits are not transaction timestamps. |
| Type widening | No STRING/BINARY-to-UUID or UUID-to-STRING widening. Explicit migration rewrites values. |
| Generated columns, CHECK constraints, invariants, defaults, identity columns | Existing expression and feature rules apply. This RFC adds no UUID identity-column generator and no uniqueness constraint. |
| Clustering and partitioning | Use unsigned UUID order for bounds and canonical partition text. Existing clustering/partitioning restrictions remain. |
| Statistics and data skipping | Full UUID bounds, numeric null counts, conservative pruning; no UUID string-prefix truncation. |
| IcebergCompatV1/V2/V3, Iceberg writer compat | Map Delta UUID to Iceberg UUID using the shared Parquet encoding. Extend applicable compatibility-mode type and feature allow-lists, and translate UUID partition values and statistics to Iceberg's representations. Existing mode-specific restrictions remain unchanged. |
| Catalog-managed tables | Existing commit-coordination and catalog requirements apply. |
| Collations, variant, timestamp without timezone, other types | UUID has no collation. A UUID inside VARIANT follows VARIANT's protocol, not the standalone UUID schema rules. Existing unrelated type rules remain. |

## Concurrency

No new action, identifier allocation or resource-claim race is introduced. Feature enablement and
schema changes use existing metadata/protocol transaction conflict rules. A writer whose snapshot
predates a conflicting schema or protocol update must revalidate before committing. UUID
generation is not a transaction-level uniqueness or coordination mechanism.

## Alternatives considered

- STRING: portable text but larger and not a UUID schema.
- BINARY or unannotated fixed bytes: compact but loses a standard UUID identity and mapping.
- Writer-only feature: insufficient because old readers cannot safely interpret UUID schemas.
- Metadata-only STRING/BINARY conversion: changes interpretation without validating or rewriting
  existing files and statistics.

## Open questions

None currently identified.

--------

# UUID primitive type

UUID is a version-agnostic 128-bit identifier value. It preserves all bit patterns, including nil,
max, reserved versions and non-RFC variants. It does not impose uniqueness or generation policy.
Byte layout follows [RFC 9562](https://www.rfc-editor.org/rfc/rfc9562).

## Enablement

A table whose schema contains UUID at any nesting depth MUST have reader version 3 and writer
version 7 and list `uuidType-dev` in both `readerFeatures` and `writerFeatures`. Other supported
features MUST be preserved. No new enablement property is required.

A writer MUST commit required protocol changes no later than the transaction introducing UUID.
Removing the last UUID column does not itself remove feature support.

## Schema

No new action or action field is introduced. The following primitive type and representations
extend existing fields:

| Existing location | Data type / representation | Requirement |
|---|---|---|
| UUID leaf in `metaData.schemaString` | JSON type name `"uuid"` | Required for a declared UUID value. Allowed in structs, arrays and map keys/values. |
| UUID payload in Parquet | `FIXED_LEN_BYTE_ARRAY(16) (UUID)` | Required wherever that UUID field is physically materialized. |
| UUID entry in `partitionValues` | Canonical lowercase UUID string | Required for a non-null UUID partition value; existing null-partition conventions apply. |
| UUID leaf in JSON `minValues` / `maxValues` | Canonical lowercase UUID string | Optional statistics, subject to existing statistics selection rules. |
| UUID leaf in `nullCount` | Long | Optional under existing statistics rules. |
| UUID leaf in parsed checkpoint min/max or partition structs | UUID, encoded as standard Parquet UUID | Required representation when that optional parsed field is materialized. |

Canonical text is 32 lowercase hexadecimal digits in `8-4-4-4-12` groups. On-disk UUID metadata
MUST use this form, even if an engine accepts additional user-input spellings.

Canonical bytes are the 16 bytes represented by those hexadecimal pairs, most significant byte
first. Version bits remain embedded; no additional version field is stored.

## Reader Requirements for UUID

Readers MUST:

- Check feature support before interpreting a snapshot with this feature.
- MUST fail if the table schema contains `uuid` at any nesting depth and `uuidType-dev` is not listed in both `readerFeatures` and `writerFeatures`.
- Preserve all 128 bits. Readers MUST NOT reject UUID values based on their version or variant
  bits; this does not relax validation of the physical encoding or textual syntax.
- Use the table schema as authority, rather than infer UUID from arbitrary strings or bytes.
- Read materialized UUID fields only from standard UUID-annotated FLBA(16); incompatible physical
  types or annotations MUST fail rather than be silently reinterpreted.
- Apply existing schema-evolution rules for missing fields, including null for a newly added
  nullable UUID field absent from an older file.
- Interpret UUID ordering as unsigned lexicographic canonical-byte order. Java signed-word
  comparison is not equivalent.
- Parse UUID partition values and min/max bounds as UUIDs, and compare them using UUID ordering.
  Record counts and null counts remain integers.
- Preserve value and type across data files, change-data files and supported checkpoints.

File skipping MAY use UUID bounds for equality, range, BETWEEN and IN predicates and null counts
for null predicates. It MUST remain conservative: missing or unusable statistics MUST NOT exclude
a potentially matching file. Malformed bounds MUST either fail validation or be ignored for
skipping, never coerced into a value that can produce false negatives.

## Writer Requirements for UUID

Writers MUST meet reader requirements and:

- Preserve the required protocol support on create, enablement and subsequent commits.
- Write the standard UUID Parquet mapping for UUID data and CDC fields, including nested fields.
- Reject unsupported UUID operations before committing an inconsistent snapshot.
- Leave existing STRING/BINARY columns unchanged unless an explicit migration is requested.
- Treat conversion of an existing STRING column as an explicit data rewrite, not metadata-only
  evolution or type widening. Historical snapshots retain their historical schema and values.
- Apply ordinary ADD COLUMN missing-value rules; they MUST NOT relabel populated STRING/BINARY
  files as UUID.
- Preserve UUID bits and type on append, UPDATE, MERGE, DELETE rewrites and OPTIMIZE.
- Preserve protocol/schema/partition/statistics information in checkpoints and log compaction,
  including V2 checkpoint sidecars when used.
- Honor existing retention rules for metadata cleanup and VACUUM.
- Preserve required UUID support and historical schema interpretation during CLONE and RESTORE;
  neither operation may create a UUID schema without the required feature.

When UUID min/max statistics are emitted, writers MUST use full canonical values and unsigned
UUID order. They MUST NOT apply STRING prefix truncation. Existing `tightBounds`, deletion-vector,
null-count and nested-column statistics rules remain applicable; this RFC adds no per-element
statistics for arrays or maps. All-null columns need not have min/max.

The same standard Parquet UUID mapping applies to optional parsed checkpoint UUID min/max and
partition fields. Existing raw JSON statistics and partition maps retain canonical text.

Delta UUID columns map directly to Iceberg UUID columns and use the same 16-byte Parquet encoding.
Delta's JSON metadata represents UUID partition values and min/max bounds as canonical UUID text.
Converters MUST translate those metadata values into Iceberg's required representations without
changing the UUID values.

Existing mode-specific restrictions remain applicable. Writers MUST reject combinations that
cannot satisfy the applicable compatibility requirements.

## Removing the feature

Feature removal is not supported initially, consistent with `timestampNtz` and `variantType`.
Dropping UUID columns does not remove the table feature.

## Examples

Minimal protocol action for an unpartitioned UUID table:

```json
{
  "protocol": {
    "minReaderVersion": 3,
    "minWriterVersion": 7,
    "readerFeatures": ["uuidType-dev"],
    "writerFeatures": ["uuidType-dev"]
  }
}
```

Metadata action:

```json
{
  "metaData": {
    "id": "b3f59464-2724-4ea8-9d91-742491b1f740",
    "format": {
      "provider": "parquet",
      "options": {}
    },
    "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"uuid\",\"nullable\":true,\"metadata\":{}}]}",
    "partitionColumns": [],
    "configuration": {}
  }
}
```

The `schemaString` field contains JSON encoded as a string. Decoded for readability:

```json
{
  "type": "struct",
  "fields": [
    {
      "name": "id",
      "type": "uuid",
      "nullable": true,
      "metadata": {}
    }
  ]
}
```

Its data field:

```text
optional fixed_len_byte_array(16) id (UUID);
```

For rows containing nil, max and SQL null, the decoded JSON content of an optional `add.stats`
string is:

```json
{
  "numRecords": 3,
  "minValues": {
    "id": "00000000-0000-0000-0000-000000000000"
  },
  "maxValues": {
    "id": "ffffffff-ffff-ffff-ffff-ffffffffffff"
  },
  "nullCount": {
    "id": 1
  }
}
```

For a separately declared UUID partition column `id`, the existing `partitionValues` map contains:

```json
{"id":"00112233-4455-6677-8899-aabbccddeeff"}
```

The existing empty-string null-partition sentinel is not the nil UUID.
An array element is expressed using the existing array schema:

```json
{"type":"array","elementType":"uuid","containsNull":true}
```

Required unsigned-order boundary:

```text
7fffffff-ffff-ffff-ffff-ffffffffffff < 80000000-0000-0000-0000-000000000000
```

## Changes to existing sections

All changes are additive; existing type rows remain unchanged.

| Existing section | Current entry | Proposed addition / clarification |
|---|---|---|
| Primitive Types | No `uuid` row | `uuid`: every 128-bit value, requiring `uuidType-dev` in both feature lists. |
| Partition Value Serialization | No UUID row | Canonical lowercase `8-4-4-4-12` UUID text; existing null convention unchanged. |
| Per-file Statistics | “String columns are cut off at a fixed prefix length.” | Append: UUID bounds are full canonical UUID values and MUST NOT be prefix-truncated; ordering is unsigned canonical-byte order. |
| Checkpoint Schema | Examples contain existing typed parsed fields only | Clarify that UUID parsed min/max and partition fields use native Parquet UUID, with long null counts. |
| Delta Data Type to Parquet Type Mappings | No UUID row | `uuid` / `fixed_len_byte_array(16)` / `UUID`. |
| IcebergCompatV2 writer requirements | Type allow-list omits `uuid`. | Add `uuid` to the allowed schema types. |
| Proposed IcebergCompatV3 writer requirements | Type allow-list omits `uuid`. | Add `uuid` to the allowed schema types. |
| Proposed IcebergWriterCompatV1 writer requirements | Type and supported-feature allow-lists omit UUID. | Add `uuid` to the type allow-list and `uuidType-dev` to the supported-feature allow-list, using the final feature name upon acceptance. |

## Appendix changes

Add a valid table-feature row:

| Feature | Readers | Writers |
|---|---|---|
| `uuidType-dev` | Required | Required |

Add a table-of-contents entry for UUID primitive type. No new Table Properties row is needed.
Before final acceptance, replace the temporary feature name consistently with the agreed final
name and reconcile the text with the tested implementation.

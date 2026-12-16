# Iceberg V4 Adaptive Metadata Tree
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/6640**

This RFC introduces a new reader-writer table feature `adaptiveMetadata` that enables Delta tables to adopt the [Apache Iceberg™ V4 adaptive metadata tree](https://s.apache.org/iceberg-single-file-commit) as their native content metadata format.

## Terminology

This RFC adopts the *adaptive metadata tree* from the Iceberg V4 spec. The following terms are used throughout:

- **content metadata**: metadata about data files and their statistics. e.g. the `add` and `remove` actions.
- **non-content metadata**: all other table state. e.g. the `protocol`, `metaData`, `domainMetadata`, and `txn` (SetTransaction) actions.
- **`adaptiveMetadata`**: the Delta table feature defined by this RFC.
- **metadata tree**: the data structure the feature adopts: a root manifest referencing leaf manifests, as defined by Iceberg's [single-file commit design](https://s.apache.org/iceberg-single-file-commit).
- **manifest**: a Parquet file of content entries (a root manifest or a leaf manifest).

## Motivation

Current Delta checkpoints rewrite the entire table state on every checkpoint, regardless of how much actually changed. This makes metadata costs proportional to table size rather than operation size, and prevents caching since checkpoint files change completely between versions.

Delta also stores all of a commit's changes directly in the commit JSON file, regardless of how large the commit is. Compared to a columnar manifest, JSON compresses roughly an order of magnitude worse than Parquet, cannot be read or written in parallel, and causes high memory pressure at both read and write time.

The `adaptiveMetadata` feature addresses these limitations by adopting a two-level tree structure where:
- A **root manifest** serves as the entry point, containing references to
  leaf manifests as well as inline data file entries
- **Leaf manifests** contain data file entries and remain stable across operations
- **Manifest Deletion Vectors (MDVs)** mark rows in leaf manifests as deleted without rewriting
  them

This design enables:
- Small tables to store all file entries inline in the root manifest (no leaf manifests needed)
- Small appends to write only to the Delta log, or at most a new root manifest
- Commits that delete files can update MDVs instead of rewriting manifests
- Metadata changes proportional to operation size
- Stable leaf manifests that can be cached effectively

## Open Questions

- **Zstandard support for readers of cached leaf descriptors.** Format version 1 requires readers that use `amtCheckpoint.leaves` to accept compressed values. Should a reader without a Zstandard decoder instead be allowed to treat compressed values as unsupported and read the root manifest?
- **Catalog transport of cached leaf descriptors.** [Binary Values in Cached Leaf Descriptors](#binary-values-in-cached-leaf-descriptors) covers `leaves` in `_last_checkpoint`. If a catalog-managed table's catalog transports the same descriptors in another form, should the same encoding apply?

--------

# Changes to existing sections

### Add File

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file)***

<ins>When the `adaptiveMetadata` table feature is enabled, the `add` action supports the `backReference` and `amtPassthrough` fields:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>backReference</ins> | <ins>Struct</ins> | <ins>Reference to the leaf-manifest entry this add supersedes in place, without a paired `remove` (e.g., a stats backfill). Null otherwise, including a DV update, where the backreference is on the paired `remove`. Contains `manifest` (String) and `pos` (Int). See [Backreferences](#backreferences).</ins> |
| <ins>amtPassthrough</ins> | <ins>Struct</ins> | <ins>Content entry fields that describe the physical file and have no native `add` field. See [Passthrough Fields](#passthrough-fields).</ins> |

<ins>When a file's `add` is folded into the metadata tree, its `clusteringProvider` and `tags` fields are stored as described in [File Metadata Fields](#file-metadata-fields).</ins>

### Remove File

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#remove-file)***

<ins>When the `adaptiveMetadata` table feature is enabled, the `remove` action must include a `backReference` when the file's entry lives in a leaf manifest, set `extendedFileMetadata` to true, and have a null `deletionTimestamp`:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>deletionTimestamp</ins> | <ins>Long</ins> | <ins>Must be null. Metadata cleanup uses tree reachability instead of timestamp-based expiration.</ins> |
| <ins>extendedFileMetadata</ins> | <ins>Boolean</ins> | <ins>Must be true. `partitionValues` and `size` are always present on the `remove`.</ins> |
| <ins>backReference</ins> | <ins>Struct</ins> | <ins>Reference to the file's entry in a leaf manifest. Null when the file has no leaf-manifest entry — either it has no entry in the tree, or its entry is inline in the root manifest. Contains `manifest` (String) and `pos` (Int). See [Backreferences](#backreferences).</ins> |
| <ins>stats</ins> | <ins>String</ins> | <ins>Must be present. Statistics of the removed file, with `numRecords` required at minimum; column statistics are included when recorded for the file. Copied from the matching `add.stats`, or converted from the file's tree entry (`record_count`, `content_stats`).</ins> |
| <ins>amtPassthrough</ins> | <ins>Struct</ins> | <ins>Copied from the removed file's `add` or content entry. See [Passthrough Fields](#passthrough-fields).</ins> |

<ins>`remove` actions are transient. During log replay a `remove` cancels the matching `add` (or, via its `backReference`, marks the corresponding tree entry deleted) and is then discarded. Removes are **not** retained as tombstones in checkpoints or in the reconstructed table state. There is no timestamp-based tombstone expiration; physical file cleanup is driven by tree reachability (see [Metadata Cleanup](#metadata-cleanup)).</ins>

<ins>Because removes carry the removed file's stats, filtered log replay can apply the same data skipping to removes as to adds: a `remove` whose stats do not match the scan filter can only cancel entries that the filter also eliminates, so both can be dropped without tracking. This keeps reconciliation state bounded when replaying a high-churn log tail.</ins>


### Last Checkpoint File

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file)***

<ins>The `_last_checkpoint` file remains a non-authoritative hint, as defined in the existing protocol. Readers discover whether a table supports `adaptiveMetadata` from the `protocol` action in the log or checkpoint, not from `_last_checkpoint`.</ins>

<ins>When the `adaptiveMetadata` table feature is enabled and a manifest commit has been written, the `_last_checkpoint` file may carry these additional fields:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>checkpointType</ins> | <ins>String</ins> | <ins>Optional. `AdaptiveMetadataTree` if the latest checkpoint is an AMT checkpoint, whether from a manifest commit or a [standalone checkpoint](#standalone-checkpoint); absent for classic/multi-part/V2 checkpoints. Unrecognized values are ignored (reader falls back to log replay).</ins> |
| <ins>amtCheckpoint</ins> | <ins>Struct</ins> | <ins>Present iff `checkpointType` is `AdaptiveMetadataTree`. Describes the latest AMT checkpoint; fields below.</ins> |

<ins>The `amtCheckpoint` struct has these fields:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>manifestCommitVersion</ins> | <ins>Long</ins> | <ins>Required for both manifest and standalone checkpoints. The version of the manifest commit that published the referenced content root.</ins> |
| <ins>contentRootVersion</ins> | <ins>Long</ins> | <ins>Required. The referenced checkpoint's `contentRoot.version`, which provides the listing floor even when `checkpoint` is omitted. Must be less than or equal to `_last_checkpoint.version`.</ins> |
| <ins>checkpoint</ins> | <ins>Array</ins> | <ins>Optional. The checkpoint contents encoded as an array of single-action objects. For a manifest checkpoint, this is the [`checkpoint` action](#checkpoint-action)'s value. For a standalone checkpoint, this contains the checkpoint file's actions, including inline `add` and `remove` actions.</ins> |
| <ins>leaves</ins> | <ins>Array</ins> | <ins>Optional. The complete list of leaf descriptors (`DATA_MANIFEST` [content entries](#content-entry-schema)) from the referenced root manifest, including their tracking information, manifest deletion vectors, and any recorded statistics. An empty array means the root references no leaf manifests.</ins> |

<ins>`amtCheckpoint` and `v2Checkpoint` are mutually exclusive, as are the `adaptiveMetadata` and `v2Checkpoint` features.</ins>

<ins>The optional fields `checkpoint` and `leaves` cache checkpoint contents and leaf descriptors for direct reuse; readers must not require them. When `checkpoint` is absent, readers compare `_last_checkpoint.version` with `amtCheckpoint.contentRootVersion` to select its source: if equal, read the `checkpoint` action from the commit file at `manifestCommitVersion`; if greater, read the standalone checkpoint file at `_last_checkpoint.version`. Equality selects the manifest commit even if a standalone checkpoint exists at that version. When `leaves` is absent, readers obtain the leaf descriptors by reading the root manifest referenced by the resolved checkpoint. Cached leaf descriptors avoid that discovery step; they do not contain the leaf files' contents.</ins>

<ins>Writers should bound the serialized size of `_last_checkpoint` using an implementation-defined byte limit. If including `checkpoint` and `leaves` would exceed that limit, writers must omit both optional fields rather than truncate their contents. Writers must retain `parts`, `checkpointType`, `amtCheckpoint.manifestCommitVersion`, `amtCheckpoint.contentRootVersion`, and the other required fields for both manifest and standalone checkpoints.</ins>

<ins>Binary values in `leaves` are serialized as JSON strings in the versioned encoding defined in [Binary Values in Cached Leaf Descriptors](#binary-values-in-cached-leaf-descriptors). A writer that cannot encode a binary value within the limits of that encoding must omit `leaves`, even if the file would be within the byte limit above; it may still write `checkpoint`. A reader that cannot decode a binary value in `leaves` must ignore the whole `leaves` field and obtain the leaf descriptors from the root manifest, as when `leaves` is absent.</ins>

<ins>The following AMT requirements apply to the existing fields in `_last_checkpoint`:</ins>

| Field Name | AMT Requirement |
| - | - |
| <ins>version</ins> | <ins>Required. Must equal `checkpointMetadata.version`.</ins> |
| <ins>size</ins> | <ins>Required. Must be `-1`, indicating that the total checkpoint action count is not reported.</ins> |
| <ins>parts</ins> | <ins>Required. Must equal the number of leaf manifests referenced by the content root plus one for the root manifest. Readers can determine the leaf count as `parts - 1` even when `leaves` is omitted.</ins> |

<ins>The embedded `checkpoint` action must include all of its inline `domainMetadata` entries, including the `delta.adaptiveMetadata` domain (see [File Metadata Fields](#file-metadata-fields)) when it exists.</ins>

### Checkpoints

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints)***

<ins>When the `adaptiveMetadata` table feature is enabled, checkpoint information may be embedded directly in Delta log entries via the `checkpoint` action, rather than stored in separate checkpoint files. See [Checkpoint Action](#checkpoint-action) for details.</ins>

<ins>The `checkpoint` action is self-contained: it embeds the content root reference along with all non-content metadata (`protocol`, `metaData`, `domainMetadata`, `txn`, and `sidecar` entries). Together with the referenced manifest tree, a single `checkpoint` action represents the complete table state up to `checkpointMetadata.version`. Log commits after that version must still be replayed.</ins>

<ins>Once `adaptiveMetadata` is enabled, writers must not produce classic (single-file, multi-part) or V2 checkpoints; checkpoint state is instead carried by the `checkpoint` action, including in [standalone checkpoints](#standalone-checkpoint).</ins>

<ins>Table-level aggregates (file count, total size, row count) are derived from the root manifest's aggregated metrics, not from a checkpoint that enumerates every file. Because checkpoints retain no remove tombstones, the count of removes is not part of checkpoint state, and multi-part checkpoint sizing based on that count does not apply.</ins>

### Action Reconciliation

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation)***

<ins>When the `adaptiveMetadata` table feature is enabled, `remove` actions are not carried through reconciliation. A `remove` is applied during replay to cancel its matching `add` (or to mark the referenced tree entry deleted) and is then dropped. The reconstructed table state and any checkpoint produced from it contain only live entries; they do not retain removes. Scans never consumed tombstones, and tree-reachability cleanup replaces the VACUUM use of tombstones, so removes have no remaining role in reconciled state.</ins>

### Log Compaction Files

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#log-compaction-files)***

<ins>When the `adaptiveMetadata` table feature is enabled, log compaction MUST preserve the source actions' `backReference` values.</ins>

<ins>A log compaction file whose version range includes the selected AMT content root's version must not be used for log replay from that content root.</ins>

### Deletion Vectors

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors)***

<ins>When the `adaptiveMetadata` table feature is enabled, inline deletion vectors (storage type `i`) are forbidden. The content entry represents deletion vectors as file references (`location`, `offset`, `size_in_bytes`, `cardinality`) with no field for inline bytes. Storage types `u` (UUID-relative) and `p` (absolute path) are supported since both resolve to file paths. When writing manifest entries, writers must resolve the `u` encoding to a relative path (e.g., `data/deletion_vector_<uuid>.bin`) for the DV `location` field. Existing inline DVs must be converted to file-based DVs before or during feature enablement.</ins>

### Metadata Cleanup

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#metadata-cleanup)***

<ins>When the `adaptiveMetadata` table feature is enabled, cleanup (both metadata cleanup and VACUUM) is **reachability-based**: a file is retained if it is reachable from live table state, and only unreachable files past their retention period may be deleted. This applies uniformly to data files, deletion vectors, manifests, and sidecars. Cleanup must not use directory layout or filename patterns to decide what is deletable — these files are referenced by explicit paths and may reside in any location.</ins>

<ins>The reachable set is computed by walking references from retained versions:</ins>

<ins>1. **Manifests**: Starting from the content root referenced by each retained `checkpoint` action, follow tree references to each retained root manifest and every leaf manifest it references. A leaf manifest may be referenced by multiple root manifests across versions; it remains reachable as long as any retained root references it.</ins>

<ins>2. **Data files and deletion vectors**: Any data file or deletion vector referenced by a reachable manifest entry, or by an `add` action in a retained log commit, is reachable.</ins>

<ins>3. **Sidecars**: Any sidecar referenced by a retained `checkpoint` action is reachable.</ins>

<ins>Files not in the reachable set may be deleted once past the retention period. Reachability is derived from the live tree, not from `remove` tombstones, so no tombstone tracking is required (see [Remove File](#remove-file)).</ins>

### Commit Provenance Information

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#commit-provenance-information)***

<ins>When the `adaptiveMetadata` table feature is enabled, writers must include a `commitInfo` action in every commit.</ins>

<ins>The `commitInfo` action supports a `dataChange` field that summarizes, at the commit level, whether the commit changed the data of the table:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>dataChange</ins> | <ins>Boolean</ins> | <ins>Whether the commit changes the logical records of the table. This must be `false` when the commit only rearranges existing data or adds new statistics without changing the table's logical records; it must be `true` otherwise. **Required when the `adaptiveMetadata` table feature is enabled**; optional otherwise, in which case readers fall back to the `dataChange` flags of the individual [file actions](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file) when it is absent.</ins> |

<ins>When the `adaptiveMetadata` table feature is enabled, writers must include the `dataChange` field in the `commitInfo` action of every commit, and readers must treat it as the source of truth for whether the commit changed data.</ins>

<ins>The `commitInfo` action also carries a `lastManifestCommit` field pointing at the most recent [manifest commit](#manifest-commit) as of that version:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>lastManifestCommit</ins> | <ins>Struct</ins> | <ins>Required from the table's first manifest commit onward; absent beforehand. Identifies the latest manifest commit up to this version. Fields below.</ins> |

<ins>The `lastManifestCommit` struct has these fields:</ins>

| Field Name | Data Type | Description |
| - | - | - |
| <ins>version</ins> | <ins>Long</ins> | <ins>The version of the manifest commit that emitted the latest [`checkpoint` action](#checkpoint-action).</ins> |
| <ins>contentRoot</ins> | <ins>Struct</ins> | <ins>A copy of the `contentRoot` entry of that `checkpoint` action. `path`, `sizeInBytes`, `version`, and `commitTimestamp` must be copied unchanged. Writers may omit `tags`. Schema defined in [Checkpoint Action Contents](#checkpoint-action-contents).</ins> |

<ins>When the `adaptiveMetadata` table feature is enabled, each log commit must carry `lastManifestCommit` forward from the prior commit, including its absence before the first manifest commit. A manifest commit must set `version` to its own commit version and `contentRoot` to a copy of the `contentRoot` of its emitted `checkpoint` action, as described above.</ins>

<ins>`version` and `contentRoot` are required, and so are the `contentRoot` fields that must be copied. Readers can therefore start reading the root manifest from `contentRoot.path` without first reading the `checkpoint` action from the commit at `version`. Readers that need `tags` must read them from that `checkpoint` action, because `lastManifestCommit` may omit them.</ins>

### Version Checksum File

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#version-checksum-file-schema)***

<ins>When the `adaptiveMetadata` table feature is enabled, the Version Checksum (CRC) file also records `lastManifestCommit` as a top-level field:</ins>

| Field Name | Data Type | Description | Optional/Required |
| - | - | - | - |
| <ins>lastManifestCommit</ins> | <ins>Struct</ins> | <ins>The latest manifest commit up to this version. Uses the same schema as `commitInfo.lastManifestCommit` and must match its value at the CRC's version.</ins> | <ins>Required from the first manifest commit onward; absent otherwise.</ins> |

<ins>CRC files remain optional. Readers may obtain `lastManifestCommit` from the CRC at the target snapshot version. If that CRC is unavailable, readers must read `commitInfo` from the original JSON commit file at that version. If that CRC is available, its `lastManifestCommit` must be identical to the counterpart from the `commitInfo` of the corresponding version.</ins>

### Writer Requirements for Column Mapping

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-column-mapping)***

The existing text reads:

> The maximum id that is assigned to a column is tracked as the table property `delta.columnMapping.maxColumnId`. This is an internal table property that cannot be configured by users. This value must increase monotonically as new columns are introduced and committed to the table alongside the introduction of the new columns to the schema.

<ins>When the `adaptiveMetadata` table feature is enabled, `delta.columnMapping.maxColumnId` also covers the IDs assigned to [file metadata fields](#file-metadata-fields). Writers must not assign an ID that appears in the file metadata field ID mapping to any column or nested field of the schema.</ins>

### Per-file Statistics

> ***Change to [existing section](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics)***

<ins>When the `adaptiveMetadata` table feature is enabled, the following additional global statistic is supported in `add.stats` and `remove.stats`:</ins>

| Name | Description |
| - | - |
| <ins>tightStats</ins> | <ins>Whether per-column statistics (`minValues`, `maxValues`, `nullCount`) are currently **tight** or **wide**. `nullCount` is covered for every column on which statistics are collected. `minValues` and `maxValues` are covered for every such column *other than* `string` columns.</ins> |

<ins>Unlike `tightBounds`, which does not cover the `minValues` and `maxValues` of `string` and timestamp columns (because timestamp bounds may be truncated down to milliseconds), `tightStats` covers the `minValues` and `maxValues` of `timestamp` and `timestamp without time zone` columns. When the `adaptiveMetadata` table feature is enabled, writers must write `tightStats` on newly added or updated files, except as described below for legacy files. When `tightStats` is explicitly present in `stats` (whether `true` or `false`), `minValues` and `maxValues` of `timestamp` and `timestamp without time zone` columns must be valid lower and upper bounds on the values in the file (stats computed from the data file are never truncated down to milliseconds). Under `tightStats`, `minValues`, `maxValues`, and `nullCount` follow the same tight (`tightStats=true`) and wide (`tightStats=false`) semantics defined for `tightBounds`, except that `timestamp` and `timestamp without time zone` columns are included in the tightness evaluation.</ins>

<ins>A table that enables `adaptiveMetadata` after it was created can contain *legacy files*: files whose `stats` have no `tightStats`, such as files added before the feature was enabled. Their timestamp `minValues` and `maxValues` may be truncated down to milliseconds, so `minValues` is still a valid lower bound, but `maxValues` may be smaller than values in the file. The statistics of a file are interpreted as follows:</ins>

| `tightBounds` present | `tightStats` present | Interpretation |
| - | - | - |
| <ins>Yes</ins> | <ins>No</ins> | <ins>Legacy file. Timestamp `minValues` and `maxValues` may be truncated down to milliseconds, so timestamp `maxValues` may not be an upper bound. `tightBounds` has its meaning from the base protocol: it does not cover the `minValues` and `maxValues` of `string`, `timestamp`, and `timestamp without time zone` columns. `tightStats` defaults to `false`.</ins> |
| <ins>No</ins> | <ins>No</ins> | <ins>Legacy file. Timestamp `minValues` and `maxValues` may be truncated down to milliseconds, so timestamp `maxValues` may not be an upper bound. `tightBounds` defaults to `true` per the default rules about `tightBounds` (see [Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics)).</ins> |
| <ins>Yes</ins> | <ins>Yes</ins> | <ins>Timestamp `minValues` and `maxValues` are valid lower and upper bounds. `tightBounds` has its meaning from the base protocol, and `tightStats` gives the tightness of all columns it covers, so `tightBounds = true` with `tightStats = false` means that only the timestamp bounds may be wide. Writers should not write `tightBounds = false` with `tightStats = true`: `tightStats = true` already means that every statistic `tightBounds` covers is tight.</ins> |
| <ins>No</ins> | <ins>Yes</ins> | <ins>Timestamp `minValues` and `maxValues` are valid lower and upper bounds. Tightness is given by `tightStats`; a reader that needs `tightBounds` takes it to equal `tightStats`.</ins> |

<ins>Readers tell legacy files apart only by the absence of `tightStats`. A writer that writes `tightStats` for a file that was a legacy file must first make its timestamp `minValues` and `maxValues` valid lower and upper bounds, either by recomputing the stats from the data file or by widening `maxValues` (for example, by adding 1 millisecond). Otherwise it must leave `tightStats` out, and the file stays a legacy file.</ins>

--------

> ***Add a new section at the [Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features) section***

# Adaptive Metadata

The `adaptiveMetadata` table feature enables Delta tables to store table state using an adaptive metadata tree structure. When enabled, commits can choose between writing changes to the Delta log (*log commits*) or producing a metadata tree with an embedded checkpoint action (*manifest commits*).

## Table Feature Enablement

The `adaptiveMetadata` table feature is supported when:
- The table is on Reader Version 3 and Writer Version 7.
- The feature `adaptiveMetadata` exists in the table `protocol`'s `readerFeatures` and `writerFeatures`.

Required table features that must also be enabled:
- `columnMapping` (`name` or `id` mode): Stable column identification across schema evolution. Both modes assign a stable field ID (`delta.columnMapping.id`) to every named field, which is all the metadata tree relies on. The mode only governs how columns are resolved inside data files; manifests are always written with Parquet `field_id` metadata and resolved by field ID, independent of the table's mode (see [Content Entry Schema](#content-entry-schema)).
- `rowTracking`: Manifest entries natively carry row-tracking fields (`first_row_id`, `sequence_number`); see [Row Tracking Compatibility](#row-tracking-compatibility)
- `domainMetadata`: Storing feature-specific metadata
- `deletionVectors`: Deletes are represented as deletion vectors, not by rewriting files
- `inCommitTimestamp`: Reliable timestamp-based metadata cleanup and time travel

`adaptiveMetadata` and `v2Checkpoint` are mutually exclusive: a table must not enable both.

## Storage Layout

When `adaptiveMetadata` is enabled, the table storage layout includes a `metadata/` directory alongside the standard `_delta_log/`:

```
table/
├── _delta_log/
│   ├── 00000000000000000042.json     # Commit with embedded checkpoint action
│   ├── 00000000000000000043.json     # Log commit (small changes only)
│   ├── _sidecars/
│   │   └── txn-v42.parquet           # Transaction identifiers sidecar
│   └── _last_checkpoint
├── metadata/                         # metadata tree
│   ├── a3d1f7e2-v42.parquet          # Root manifest (UUID + version)
│   ├── 7c2e8f1a-m0.parquet           # Leaf manifest
│   └── e9f4a2b1-m0.parquet           # Leaf manifest
└── ... data files ...
```

Filenames and directory layout shown above are illustrative. The protocol does not prescribe manifest naming conventions or file locations: manifests, data files, and deletion vectors are referenced by explicit paths (relative to the table root, or absolute URIs) and may reside anywhere the writer places them, including outside the directories shown. Readers locate files via those path references, not by directory or filename pattern, and cleanup determines what to delete by reachability (see [Metadata Cleanup](#metadata-cleanup)), not by layout.

The `metadata/` directory is the default and recommended location for manifests. Manifest paths in the protocol are stored as **relative paths from the table root** (e.g., `metadata/root-v42.parquet`). A path is relative if it does not contain a URI scheme. Relative paths are resolved by joining the table location and the relative path with a `/` separator (`table_location + "/" + relative_path`). Absolute paths (with a URI scheme) are used as-is. Relative paths must not start with `/` and table locations must not end with `/` to avoid duplicate separators. This follows the [Iceberg V4 relative paths specification](https://iceberg.apache.org/spec/#paths-in-metadata).

The `_delta_log/_sidecars/` directory stores auxiliary data that is too large to embed in the checkpoint action.

## Checkpoint Action

When a manifest commit occurs, the Delta log entry contains a self-contained `checkpoint` action whose value is an array of the actions needed to reconstruct the full table state — the content root reference plus all non-content metadata:

```json
{
  "checkpoint": [
    { "checkpointMetadata": { "version": 42 } },
    { "contentRoot": { "path": "metadata/a3d1f7e2-v42.parquet", "sizeInBytes": 1024, "version": 42, "commitTimestamp": 1234567890000, "tags": {} } },
    { "protocol": { "minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["columnMapping", "deletionVectors", "adaptiveMetadata"], "writerFeatures": ["columnMapping", "deletionVectors", "domainMetadata", "rowTracking", "adaptiveMetadata"] } },
    { "metaData": { "id": "af23c9d7-fff1-4a5a-a2c8-55c59bd782aa", "name": "my_table", "schemaString": "{...}", "partitionColumns": [], "configuration": {}, "createdTime": 1234567890000 } },
    { "domainMetadata": { "domain": "delta.rowTracking", "configuration": "{\"rowIdHighWaterMark\": 1000000}", "removed": false } },
    { "txn": { "appId": "streaming-app-1", "version": 100, "lastUpdated": 1234567890000 } },
    { "sidecar": { "type": "txn", "path": "txn-v42.parquet", "sizeInBytes": 2048, "modificationTime": 1234567890000, "tags": {} } }
  ]
}
```

The array wrapper is used only when the checkpoint is embedded inline in a commit's Delta log entry or in [last checkpoint file](#last-checkpoint-file)'s `amtCheckpoint` field. In a [standalone checkpoint](#standalone-checkpoint), these same actions are stored as separate rows (one action per row) with no enclosing `checkpoint` array — the checkpoint file itself is the grouping.

### Checkpoint Action Contents

The `checkpoint` action is an array of action entries. Each entry is one of:

| Action | Description |
|--------|-------------|
| `checkpointMetadata` | Contains `version`: the table version up to which the checkpoint is complete. May be less than or equal to the commit version (e.g., commit v100 may checkpoint v50). Checkpoint versions must be non-decreasing across all checkpoint actions in the log. |
| `contentRoot` | Reference to the root manifest: `path` (relative to the table root, or an absolute URI), `sizeInBytes`, `version`, `commitTimestamp`, and `tags` (`Map[String, String]`). `version` is the table version the root reflects and must be `<= checkpointMetadata.version`; the two are equal in a manifest commit, and less in a standalone checkpoint (the gap is covered by inline file actions). A metadata tree can only be produced as of a version at which In-Commit Timestamps are enabled. `commitTimestamp` is the in-commit timestamp (milliseconds since the Unix epoch) of the commit at `version`. `tags` allow writers to record additional optional metadata about the manifest tree. |
| `protocol` | The Protocol action at this checkpoint version. |
| `metaData` | The Metadata action at this checkpoint version. |
| `domainMetadata` | A DomainMetadata action. System domains (keys prefixed with `delta.`) must appear here; user domains may appear here or in a sidecar. |
| `txn` | A SetTransaction action (`appId`, `version`, `lastUpdated`). May appear here or in a sidecar. |
| `sidecar` | A sidecar reference for spilled user domain metadata or txns: `type` (`txn` or `domainMetadata`), `path`, `sizeInBytes`, `modificationTime`, `tags`. File-level metadata is stored in the content tree, not in sidecars. |

System domain metadata (domains prefixed with `delta.`) must always appear as `domainMetadata` entries in the checkpoint action; it is small and required for correctness. User domain metadata and `txn`s may appear as entries, in sidecars, or split across both.

For both user domain metadata and `txns`, inline and sidecar storage may coexist: a small inline set and one or more sidecars can be present together. The only constraint is per-key uniqueness — a given `appId` (or `domain`) must appear in exactly one place, whether inline or in a single sidecar, never in more than one. Each sidecar carries a `type` field (`txn` or `domainMetadata`) identifying which kind it holds, and a kind may be split across multiple sidecars of the same `type`. The complete set of transaction identifiers (or user domain metadata) at `checkpointMetadata.version` is the union of the inline entries and all sidecars of the corresponding type.

## Backreferences

When `adaptiveMetadata` is enabled, `remove` and `add` actions carry a `backReference` field that identifies where the file's existing entry is located in the metadata tree. Backreferences are only needed to locate entries in **leaf** manifests: leaf manifests are not read exhaustively on every commit, so a writer needs the (manifest, position) pair to find and supersede a leaf entry without scanning the leaves. Entries inline in the root manifest never carry a backreference.

A backreference is therefore non-null only when the file has a live entry in a leaf manifest. It is null when the file has no manifest entry (it exists only in the Delta log) or when its entry is inline in the root manifest.

The action that invalidates the existing tree entry carries the backreference:

- **Pure delete**: the `remove` carries it; the old entry becomes `DELETED`.
- **DV update**: expressed as a `remove` of the file with its old DV plus an `add` of the same file with the new DV. The `remove` carries the backreference (old entry becomes `REPLACED`); the new `add` carries none.
- **Re-add** (e.g., a stats backfill): there is no paired `remove`, so the `add` re-adds the file in place and carries the backreference (old entry becomes `REPLACED`).

An `add` thus carries a backreference only when it re-adds a file with no paired `remove`.

A backreference is meaningful only relative to the tree it was computed from. A commit's backreferences are valid only if that tree is still the latest tree when the commit commits. If a concurrent manifest commit has produced a newer tree (e.g., compaction moved entries between manifests), the backreferences are stale and must be recomputed against the new tree before the commit can proceed (see [Conflict Resolution](#conflict-resolution)). The newer tree can have the same `contentRoot.version`.

Backreferences enable efficient [Manifest Deletion Vector (MDV)](#manifest-deletion-vectors-mdvs) creation during manifest commits: writers can directly construct MDVs from backreferences without scanning leaf manifests. The engine must propagate (manifest, position) metadata through the planning pipeline so it is available at commit time.

### Remove with Backreference

```json
{
  "remove": {
    "path": "data/part-00001.parquet",
    "dataChange": true,
    "deletionVector": {
      "storageType": "u",
      "pathOrInlineDv": "ab^-aqEH",
      "offset": 4,
      "sizeInBytes": 40,
      "cardinality": 6
    },
    "backReference": {
      "manifest": "metadata/leaf-m1.parquet",
      "pos": 17
    }
  }
}
```

### Add with Backreference (Re-add)

When an `add` re-adds a file in place with no paired `remove` (e.g., `OPTIMIZE` backfilling stats on a file), the backreference points to the old entry. (A DV update instead carries the backreference on its `remove`.)

```json
{
  "add": {
    "path": "data/part-00001.parquet",
    "size": 1234567,
    "stats": "{\"numRecords\":1000,\"minValues\":{\"id\":1},\"maxValues\":{\"id\":1000},\"tightStats\":true}",
    "backReference": {
      "manifest": "metadata/leaf-m1.parquet",
      "pos": 17
    }
  }
}
```

### Backreference Fields

| Field | Type | Description |
|-------|------|-------------|
| `manifest` | String | Path to the leaf manifest containing this file, relative to the table root (e.g., `metadata/leaf-m1.parquet`) |
| `pos` | Int | Row position (0-indexed) of the file entry within the manifest |

## Content Entry Schema

Both root and leaf manifests use a single unified entry schema, following the [Iceberg V4 content entry design](https://github.com/apache/iceberg/pull/15049). Certain fields are only applicable to specific `content_type` values (noted below). Manifests are Parquet files. Writers must set Parquet `field_id` metadata on all fields so that readers can resolve them by field ID, and **readers must resolve fields by field ID, not by name.**

Leaf manifests contain entries for data files only (`content_type` = DATA). They cannot reference other manifests: this enforces a two-level tree hierarchy (root -> leaves only).

The root manifest contains entries of the following types:

| `content_type` Value | Description |
|----------------------|-------------|
| `DATA` (0) | Inline data file entry (for small appends), may include `deletion_vector` |
| `DATA_MANIFEST` (3) | Reference to a leaf manifest containing data file entries |

**Note:** Deletion vectors are combined with data file entries via the `deletion_vector` field, not stored as separate `POSITION_DELETES` entries. Equality deletes (`EQUALITY_DELETES`, content_type 2) are not supported.

### Entry Fields

| Field ID | Field Name | Delta Type | Required | Applicable To | Description |
|----------|------------|------------|----------|---------------|-------------|
| 147 | `tracking` | Struct ([Tracking](#tracking)) | Required | All | Tracking information for this entry |
| 134 | `content_type` | Int | Required | All | 0=DATA, 3=DATA_MANIFEST |
| 100 | `location` | String | Required | All | Path relative to table root (e.g., `metadata/leaf-m1.parquet` or `data/part-00001.parquet`). May be absolute URI. |
| 101 | `file_format` | String | Required | All | File format name. Delta only supports `parquet`. |
| 102 | `partition` | Struct | Optional | DATA | Partition data tuple. Struct fields are keyed by partition `field-id` (`1000 + i` for the i-th partition column). |
| 103 | `record_count` | Long | Required | All | Number of records in the file |
| 104 | `file_size_in_bytes` | Long | Required | All | Total file size in bytes |
| 141 | `spec_id` | Int | Optional | All | Partition spec ID used for this entry |
| 146 | `content_stats` | Struct ([Content Stats](#content-stats)) | Optional | All | Per-column statistics |
| 151 | `tight_stats` | Boolean | Optional | All | When true, the entry's `content_stats` are tight (see [Content Stats](#content-stats)). When absent, readers must assume the stats are not tight. |
| 140 | `sort_order_id` | Int | Optional | DATA | Sort order ID for this file. If missing or unknown, the order is assumed to be unsorted. |
| 148 | `deletion_vector` | Struct ([Deletion Vector](#deletion-vector)) | Optional | DATA | Deletion vector for the data file |
| 150 | `manifest_info` | Struct ([Manifest Info](#manifest-info)) | Optional | DATA_MANIFEST | Manifest-level summary and MDV |
| 131 | `key_metadata` | Binary | Optional | All | Implementation-specific key metadata for encryption |
| 132 | `split_offsets` | Array\<Long\> (element ID 133) | Optional | DATA | Row group split offsets. Must be sorted ascending. |

### Tracking

| Field ID | Field Name | Delta Type | Required | Description |
|----------|------------|------------|----------|-------------|
| 0 | `status` | Int | Required | 0=EXISTING, 1=ADDED, 2=DELETED, 3=REPLACED, 4=MODIFIED |
| 1 | `snapshot_id` | Long | Optional | Snapshot ID where entry was added or deleted. Inherited when null. |
| 3 | `sequence_number` | Long | Optional | Data sequence number. Inherited when null and status=ADDED. |
| 4 | `file_sequence_number` | Long | Optional | File sequence number (when file was physically added). Inherited when null and status=ADDED. |
| 5 | `dv_snapshot_id` | Long | Optional | Snapshot ID where DV was added or updated. Null when no DV. |
| 142 | `first_row_id` | Long | Optional | Starting row ID for this file (DATA) or manifest (DATA_MANIFEST) |
| 6 | `deleted_positions` | Binary | Optional | Bitmap of positions deleted in this commit (DATA_MANIFEST only, for CDF) |
| 7 | `replaced_positions` | Binary | Optional | Bitmap of positions replaced in this commit (DATA_MANIFEST only, for CDF) |

**Status values:** `status` is required and always materialized (never null). Each entry has exactly one status.

Only `EXISTING`, `ADDED`, and `MODIFIED` entries are live (visible to scans). `DELETED` and `REPLACED` entries are not live and exist only for change data feed (CDF) reconstruction. A file path has at most one live entry in the tree at any time.

- `EXISTING` (0): Unchanged from previous commit. Live.
- `ADDED` (1): New in this commit. Live.
- `DELETED` (2): Removed in this commit. Not live.
- `REPLACED` (3): Superseded (e.g., DV added/changed). Not live. A
  new DATA entry with updated metadata exists elsewhere in the tree as the live entry for this file path.
- `MODIFIED` (4): When a data file's deletion vector is updated. Live.

Non-live entries are transient: they are dropped in the next manifest commit that rewrites the affected manifest (root or leaf).

**Inheritance:** Inheritance applies only to leaf manifest entries inheriting from the root. Following the [Iceberg specification](https://iceberg.apache.org/spec/#sequence-number-inheritance):

1. A writer creates a leaf manifest with `ADDED` entries. Tracking
   fields like `sequence_number` are null because the commit version is not yet assigned.
2. The writer creates the root manifest with a `DATA_MANIFEST` entry
   referencing the leaf. The `DATA_MANIFEST` entry has explicit (non-null) tracking values assigned at commit time.
3. A reader encounters a null tracking field in a leaf entry and
   inherits the value from the `DATA_MANIFEST` entry in the root that references that leaf.

The fields that support inheritance:

- **`snapshot_id`**: Inherited when null.
- **`sequence_number`**: Inherited when null and status is `ADDED`.
- **`file_sequence_number`**: Inherited when null and status is `ADDED`.
- **`first_row_id`**: Inherited when null.
- **`dv_snapshot_id`**: Not inherited. Null means no DV is present.

Root manifest entries must always have explicit (non-null) tracking values since there is nothing above them to inherit from.

Leaf manifests are immutable. Entries stay `ADDED` with null tracking fields forever. The `DATA_MANIFEST` entry in the root tracks the manifest's lifecycle (`ADDED` -> `EXISTING` across commits), but individual entries in the leaf do not change. This allows writers to create a leaf manifest once and reuse it across commit retries. Only the root manifest needs to be updated on retry.

After manifest compaction, inherited values must be materialized in the new leaf manifest with `status=EXISTING`, since compacted entries originate from different commits and cannot share a single inherited value from the root.

### Deletion Vector

Tracks where a DV blob can be read. Only for `content_type` = DATA entries.

| Field ID | Field Name | Delta Type | Required | Description |
|----------|------------|------------|----------|-------------|
| 155 | `location` | String | Required | Path to file containing the DV |
| 144 | `offset` | Long | Required | Offset in the file where DV content starts |
| 145 | `size_in_bytes` | Long | Required | Length of DV content in the file |
| 156 | `cardinality` | Long | Required | Number of set bits (deleted rows) in the vector |

### Manifest Info

Summary information for `content_type` = DATA_MANIFEST entries. Includes the manifest format version, file/row counts, and the Manifest Deletion Vector (MDV). Field IDs and semantics follow the [`manifest_info` struct](https://iceberg.apache.org/spec/#manifest-info-fields) in the Iceberg V4 specification.

| Field ID | Field Name | Delta Type | Required | Description |
|----------|------------|------------|----------|-------------|
| 521 | `format_version` | Int | Required | Iceberg format version used to write the manifest. Should be set to 4, referring to Iceberg V4. |
| 504 | `added_files_count` | Int | Required | Number of files added |
| 505 | `existing_files_count` | Int | Required | Number of existing files |
| 506 | `deleted_files_count` | Int | Required | Number of deleted files |
| 523 | `replaced_files_count` | Int | Required | Number of replaced files |
| 525 | `modified_files_count` | Int | Required | Number of modified files |
| 512 | `added_rows_count` | Long | Required | Number of rows in added files |
| 513 | `existing_rows_count` | Long | Required | Number of rows in existing files |
| 514 | `deleted_rows_count` | Long | Required | Number of rows in deleted files |
| 524 | `replaced_rows_count` | Long | Required | Number of rows in replaced files |
| 526 | `modified_rows_count` | Long | Required | Number of rows in modified files |
| 516 | `min_sequence_number` | Long | Required | Minimum data sequence number of all live entries in the manifest |
| 522 | `dv` | Binary | Optional | MDV bitmap of positions in the referenced leaf manifest that are not live. The number of marked positions is stored in the bitmap header (see the [Mumbling bitmap](https://iceberg.apache.org/mumbling-spec/) spec). |

### Manifest Deletion Vectors (MDVs)

MDVs track which entries in a leaf manifest are not live. The `dv` field in `manifest_info` contains all invalidated positions (cumulative, used for reading). The `deleted_positions` and `replaced_positions` fields in `tracking` represent what changed in the current commit only (used for CDF). All three bitmaps are encoded using the [Mumbling bitmap](https://iceberg.apache.org/mumbling-spec/) spec:

- **`manifest_info.dv`**: Cumulative set of all invalidated positions. Grows
  monotonically. Used by readers to skip entries.
- **`tracking.deleted_positions`**: Positions newly deleted in this
  commit (for CDF).
- **`tracking.replaced_positions`**: Positions newly replaced in this
  commit (for CDF).

A position cannot be set in both `deleted_positions` and `replaced_positions` simultaneously.

When a `DATA_MANIFEST` entry has a non-null MDV, its `content_stats` are stale: aggregate bounds and counts still include values from invalidated entries. Writers must set `tight_stats = false` on the `DATA_MANIFEST` entry when an MDV is present. After compaction clears the MDV, stats are recomputed from live entries only and `tight_stats` can be true again.

### Content Stats

The `content_stats` field (ID 146) uses Iceberg V4's typed column statistics structure, as defined in the [Iceberg V4 specification](https://iceberg.apache.org/spec/#content-stats).

The `content_stats` struct is optional on the entry, and each per-column stats struct within it is also optional. Writers are not required to produce stats for every column.

Only leaf (primitive) columns get stats structs. Complex types (struct, list, map) do not. The stats structs are flat fields in `content_stats`, not nested under parent types. Field IDs are deterministically calculated from table field IDs:

| Table Field ID | Stats Struct Field ID | Calculation |
|----------------|----------------------|-------------|
| 0 | 10000 | 10_000 + 200 × 0 |
| 1 | 10200 | 10_000 + 200 × 1 |
| 2 | 10400 | 10_000 + 200 × 2 |
| 100 | 30000 | 10_000 + 200 × 100 |

Each per-column stats struct contains:

| Offset | Field Name | Delta Type | Included For | Description |
|--------|------------|------------|--------------|-------------|
| +1 | `lower_bound` | (typed) | all primitives | Lower bound, type matches the table column type |
| +2 | `upper_bound` | (typed) | all primitives | Upper bound, type matches the table column type |
| +3 | `value_count` | Long | all | Number of values (including nulls and NaN) |
| +4 | `null_value_count` | Long | optional fields | Number of null values |
| +5 | `nan_value_count` | Long | float, double | Number of NaN values |
| +6 | `total_bytes` | Long | string, binary, variant, geometry, geography | Estimated uncompressed in-memory bytes of non-null values |

Implementations are not required to write a stats struct for every table field. If any field is missing from the struct, readers must assume it is unknown.

Stats structs are also written for field IDs that do not belong to any schema column; see [File Metadata Fields](#file-metadata-fields).

**Stats tightness.** Tightness is tracked per entry by `tight_stats`, not per column, following [Stats Tightness](https://iceberg.apache.org/spec/#stats-tightness) in the Iceberg V4 specification. An entry's stats are tight when, over its live rows, `lower_bound` and `upper_bound` of fixed-length types equal the minimum and maximum values, and `value_count`, `null_value_count`, and `nan_value_count` equal the counts. Whatever the value of `tight_stats`, bounds of `string` and `binary` columns are never tight because they may be truncated, and bounds of `geometry` and `geography` columns are never tight because they are bounding boxes. For `variant` columns, a bound present for a normalized JSON path is tight under the same rules as the path's value type. No other stats field is covered by tightness. When `tight_stats` is `false` or absent, `lower_bound` must be less than or equal to every live value and `upper_bound` must be greater than or equal to every live value.

**Aggregation rules** (for manifest-level stats in root manifest `DATA_MANIFEST` entries, computed over constituent leaf entries):

If any child entry is missing a stats field, the aggregate for that field must be null. Aggregation is only valid when all children have the field present.

- `value_count`, `null_value_count`, `nan_value_count`: sum
- `lower_bound`: min of non-null child values
- `upper_bound`: max of non-null child values
- `total_bytes`: must be null at the manifest level

File metadata field IDs are not aggregated; see [File Metadata Fields](#file-metadata-fields).

A `DATA_MANIFEST` entry's `tight_stats` may be `true` only if every constituent entry has `tight_stats = true` and the entry has no MDV.

### Stats Reconciliation

Delta `add` actions carry statistics as a JSON `stats` string (`numRecords`, `nullCount`, `minValues`, `maxValues`, `tightStats`, `tightBounds`), keyed by physical column name. Manifest entries carry the same information as `content_stats`, keyed by column-mapping field ID and stored in each field's type. A live file's stats exist as `add.stats` while it is only in the Delta log, and as `content_stats` once it is folded into the tree — never both. Readers must treat the two representations as equivalent for data skipping. `remove` actions carry a copy of the removed file's stats so that log replay can prune them (see [Remove File](#remove-file)).

When writing a log `add` into an AMT manifest, writers convert `add.stats` to `content_stats` as follows. Field IDs are the schema's column mapping IDs (`delta.columnMapping.id`), which are assigned in both `name` and `id` mode: the stats key (a physical column name) is matched to the schema field with that `delta.columnMapping.physicalName`, and that field's ID keys the stats struct. `minValues`/`maxValues` are converted from their JSON representation to the field's typed value.

| Delta `add.stats` | V4 `content_stats` |
|-------------------|--------------------|
| `numRecords` | entry `record_count` (field 103) |
| `nullCount[col]` | `null_value_count` |
| `minValues[col]` | `lower_bound` |
| `maxValues[col]` | `upper_bound` |
| `tightStats` | `tight_stats` |

`value_count` and `nan_value_count` have no Delta source and are left unpopulated (readers treat them as unknown). `tightStats` carries Delta's wide-stats-under-deletion-vectors semantics to `tight_stats`, consistent with `DATA_MANIFEST` entries having `tight_stats = false` when an MDV is present. Both flags cover the bounds and null counts of every column, and neither covers `string` bounds.

For a `DATA` entry whose `tight_stats` is `false` or absent, `null_value_count` has the same meaning as a wide `nullCount` (see [Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics)). A value of 0 means that no live row is null in that column, and a value equal to `record_count` means that every live row is null. Any other value carries no information, and readers must treat it as absent.

**Legacy files.** The timestamp `maxValues` of a legacy file may be smaller than values in the file (see [Per-file Statistics](#per-file-statistics)), but `upper_bound` must be greater than or equal to every value in the file. When writing a legacy `add` into an AMT manifest, writers must therefore widen the `maxValues` of every `timestamp` and `timestamp without time zone` column before writing it as `upper_bound`, for example by adding 1 millisecond. `minValues` is written to `lower_bound` unchanged. The entry of a legacy file must have `tight_stats = false` if `tightBounds` is `false` or if any column on which statistics are collected has type `timestamp` or `timestamp without time zone`. Otherwise, the entry may have `tight_stats = true`.

When a manifest entry is converted back to an `add` or `remove` action, writers must write `tightStats` with the value of `tight_stats` (`false` when `tight_stats` is absent), and must write timestamp `minValues` and `maxValues` at the full precision of the corresponding type. The resulting action is not a legacy file, so its timestamp `maxValues` is a valid upper bound and must not be widened again.

### File Metadata Fields

`add` action fields that have no counterpart in the [content entry schema](#content-entry-schema) are stored as *file metadata fields*. Each file metadata field is assigned a field ID, and its value is stored in the `lower_bound` of the [Content Stats](#content-stats) struct for that field ID.

The file metadata fields are:

| Key | `add` field | `lower_bound` type |
| - | - | - |
| `clusteringProvider` | `clusteringProvider` | String |
| `tags` | `tags` | Variant |

The type of each field's `lower_bound` is given in the table. It is not the type of a table column. Only `lower_bound` is used. Readers must ignore the other fields of the stats struct.

For `tags`, `lower_bound` is a variant object with one field per tag key. Each field name is the tag key. A null tag value is stored as a variant null. Writers may store a non-null tag value as a variant integer only if the value is the canonical decimal form of a signed 64-bit integer. They may use any variant integer type that holds the value. Writers must store all other non-null tag values as variant strings.

Canonical decimal form consists of ASCII digits `0` through `9`, with a leading `-` if and only if the integer is negative. It has no leading zeros, and zero is `0`.

| Tag string | Allowed variant types |
| - | - |
| `"42"`, `"-42"`, `"0"`, `"-9223372036854775808"` | Integer or string |
| `"042"`, `"+42"`, `"-0"`, `"4.0"`, `" 42"`, `"9223372036854775808"` | String only |

#### Field ID Mapping

The mapping from file metadata field to field ID is stored in the system domain `delta.adaptiveMetadata`. Its `configuration` is a JSON object with this field:

| Field Name | Data Type | Description | Optional/Required |
| - | - | - | - |
| fileMetadataFieldIds | Map[String, Int] | Maps each file metadata field key to its assigned field ID. | required |

To assign field IDs to new keys, a writer must, in a single commit:
1. Choose a different field ID for each new key. Each ID must be greater than the current value of `delta.columnMapping.maxColumnId`.
2. Write a `metaData` action that sets `delta.columnMapping.maxColumnId` to a value not less than any field ID assigned in the commit.
3. Write the `delta.adaptiveMetadata` domain with the new keys and their field IDs.

A field ID must be assigned no later than the commit that first writes a manifest entry carrying a value for that field. Once assigned, a field ID must not change, and neither the entry nor the `delta.adaptiveMetadata` domain may be removed while `adaptiveMetadata` is supported. After `adaptiveMetadata` is removed, the `delta.adaptiveMetadata` domain may be removed. If the feature is added again, writers assign field IDs again, and the new IDs can differ from the earlier IDs.

#### Reader Requirements for File Metadata Fields

- Readers must obtain the field ID mapping from the `delta.adaptiveMetadata` domain at the snapshot version, from the `checkpoint` action, log replay, or the `domainMetadata` field of the [Version Checksum File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#version-checksum-file-schema).
- When reconstructing an `add` action from a `DATA` entry, readers must set each file metadata field from `lower_bound` (field ID `10_000 + 200 × id + 1`) of the stats struct for its field ID `id`. A null `lower_bound` or missing stats struct means the field is absent on the `add`.
- Readers must read variant values in manifests as defined by the [Parquet Variant encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md), even when the table does not support the `variantType` feature.
- For `tags`, readers must reconstruct a `Map[String, String]` using each variant field name as the tag key. Readers must use a variant string unchanged, convert a variant integer of any width to canonical decimal form, restore a variant null as a null value, and fail on any other variant type.
- Readers must ignore stats structs for file metadata field IDs in `DATA_MANIFEST` entries.
- Readers must ignore keys in the mapping that they do not recognize. Such a key maps to an `add` field that the reader does not know, and the reader also ignores that field on an `add` read from the log. A new field that readers must understand is added with its own reader feature.

#### Writer Requirements for File Metadata Fields

- When writing a `DATA` entry for an `add`, writers must store each non-null file metadata field in `lower_bound` of the stats struct for its field ID, except that they must not store an empty `tags` map. Writers must not truncate the stored value, including variant field names and values.
- Writers must not shred the `tags` value.
- Writers must not write stats structs for file metadata field IDs in `DATA_MANIFEST` entries.
- When copying or rewriting a `DATA` entry (for example during [Manifest Compaction](#manifest-compaction)), writers must preserve the stats struct for each field ID in the field ID mapping.

#### Example

A table with `delta.columnMapping.maxColumnId` = `99` assigns field IDs `100` to `clusteringProvider` and `101` to `tags` in one commit, raising `delta.columnMapping.maxColumnId` to `101`. The domain configuration is:

```json
{"fileMetadataFieldIds": {"clusteringProvider": 100, "tags": 101}}
```

and the `domainMetadata` action is:

```json
{
  "domainMetadata": {
    "domain": "delta.adaptiveMetadata",
    "configuration": "{\"fileMetadataFieldIds\":{\"clusteringProvider\":100,\"tags\":101}}",
    "removed": false
  }
}
```

An `add` with `"clusteringProvider": "liquid"` is stored in its `DATA` entry's `content_stats` as the string `"liquid"` in `lower_bound` (field ID 30001) of stats struct 30000.

An `add` with `"tags": {"label": "042", "n": "42"}` can store the variant object `{"label": "042", "n": 42}` in `lower_bound` (field ID 30201) of stats struct 30200. The value `"042"` must be a variant string. The value `"42"` can be the variant integer `42`, as shown, or the variant string `"42"`.

## Passthrough Fields

The `amtPassthrough` struct on `add` and `remove` actions holds content entry fields that describe the physical file and have no native `add` field:

| Field Name | Data Type | Mapped Content Entry Field | Description |
|------------|-----------|---------------------|-------------|
| `spec_id` | Int | 141 `spec_id` | Partition spec ID of the file |
| `sort_order_id` | Int | 140 `sort_order_id` | Sort order ID of the file |
| `key_metadata` | Binary | 131 `key_metadata` | Encryption key metadata of the file |
| `split_offsets` | Array\<Long\> | 132 `split_offsets` | Split offsets of the file |

All fields are optional. Writers should omit the struct when every field is null. In JSON, `key_metadata` is a base64-encoded string.

Delta does not transform these fields. A writer that commits an `add` or `remove` for a file that is live in the table must copy them unchanged from the file's current `add` or content entry.

When converting an `add` or `remove` to a content entry, writers copy each non-null passthrough field into its entry field. When producing an `add` from a content entry, readers and writers copy each non-null entry field into the passthrough after resolving inheritance.

## Snapshot ID Generation

The `snapshot_id` field in tracking identifies when content was added or modified. Writers must generate a unique long value for each manifest commit.

## Row Tracking Compatibility

Delta's row tracking fields map to Iceberg V4 tracking as follows:

| Delta Field | Iceberg Tracking Field | Field ID |
|-------------|-------------------|----------|
| `baseRowId` | `first_row_id` | 142 |
| `defaultRowCommitVersion` | `sequence_number`, `file_sequence_number` | 3, 4 |
| `rowIdHighWaterMark` | `next-row-id` | - |

The `rowIdHighWaterMark` in the `delta.rowTracking` domain metadata remains the authoritative row ID allocator. It is the highest assigned row ID, while Iceberg's `next-row-id` table metadata field is the next unassigned one, so `next-row-id` resolves to `rowIdHighWaterMark + 1`.

When `adaptiveMetadata` is enabled, Iceberg's `sequence_number` (data sequence number) and `file_sequence_number` are both set to the Delta commit version of the `add` action that introduced the file, and always resolve to the same value. In Iceberg these can diverge: the data sequence number records the relative age of a file's content and is used to decide which delete files apply to a data file, so a rewritten file (e.g., compaction) can keep an older data sequence number than the commit that physically wrote it. Delta has no such notion because it binds deletion vectors directly to their data file rather than resolving delete application by sequence number, so there is never a reason for the two to differ. `file_sequence_number` is required by Iceberg's inheritance model but Delta does not read it back.

For ADDED entries in leaf manifests, both are null and inherited from the `DATA_MANIFEST` entry in the root (see [Inheritance](#inheritance)). For EXISTING entries (e.g., after compaction), both are materialized.

On compaction, the output file is a new physical file at the compaction commit version, so all three file-level fields (`defaultRowCommitVersion`, `sequence_number`, `file_sequence_number`) are the compaction version. The original per-row values are preserved by materializing them into the row tracking columns of the output Parquet file (see [Materialized Row Tracking Columns](#materialized-row-tracking-columns)).

### Materialized Row Tracking Columns

Row tracking values that must survive file rewrites are stored in the materialized row ID and row commit version columns of the data files (see [Row Tracking](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#row-tracking)). The physical names of these columns are table-specific, so writers must set Parquet `field_id` metadata on them using the field IDs that the [Iceberg specification reserves](https://iceberg.apache.org/spec/#reserved-field-ids) for row lineage, and readers must resolve them by field ID, not by name:

| Materialized Column | Iceberg Row Lineage Field | Field ID |
|---------------------|---------------------------|----------|
| Row ID (`delta.rowTracking.materializedRowIdColumnName`) | `_row_id` | 2147483540 |
| Row commit version (`delta.rowTracking.materializedRowCommitVersionColumnName`) | `_last_updated_sequence_number` | 2147483539 |

A null (or absent) materialized value resolves to the same result under both protocols: the row ID is the entry's `first_row_id` plus the row's physical position in the file, and the last updated sequence number is the entry's data sequence number. Because `sequence_number` is the Delta commit version, materialized row commit versions are valid `_last_updated_sequence_number` values without conversion.

## Partition Specs

Iceberg uses **partition specs** to define how a table is partitioned. Each partition spec has a unique `spec_id` and describes the partition columns.

Delta defines partitioning via `partitionColumns` in the table metadata, supports only identity partitioning, and does not support partition evolution. When `adaptiveMetadata` is enabled, the `partition` struct schema is derived deterministically from `partitionColumns`: the i-th column (0-based) is assigned partition `field-id = 1000 + i` and typed as that column's type. Writers and readers derive the same assignment from `partitionColumns`.

## Partition Values

Partition values are stored in the `partition` struct (field ID 102) on each DATA entry. The struct has one field per partition column, keyed by `field-id = 1000 + i` and typed as the i-th partition column's type.

When producing manifest entries, writers convert Delta's `partitionValues` string map to the typed `partition` struct: each value is parsed into its column's type and placed at that column's `field-id`. When reading manifest entries back into Delta actions, readers extract each value by `field-id = 1000 + i` and map it back to the i-th partition column.

Because partition column values are materialized in the data files (see [Writer Requirements](#writer-requirements)), readers read them from the file like any other column; the `partition` struct is used only for partition pruning.

## Commit Types

Writers can produce two types of commits:

### Log Commit

A **log commit** writes changes directly to the Delta log JSON file without updating the metadata tree. This is suitable for:
- Small appends (few files added)
- Metadata-only changes (schema updates, table properties)

Log commits contain standard Delta actions (`add`, `remove`, `metadata`, etc.) without a `checkpoint` action.

### Manifest Commit

A **manifest commit** produces a new metadata tree and includes an embedded `checkpoint` action in the Delta log.

Writers should trigger manifest commits to limit the number of JSON log files and the volume of JSON bytes readers must consume. The specific thresholds are implementation-defined.

Manifest commits have the following characteristics:

1. **File actions may be logged**: A manifest commit may also
   write `add` and `remove` actions to the Delta log, in addition to updating the metadata tree. The `checkpointMetadata.version` may be less than the commit version (the tree covers up to `checkpointMetadata.version`; remaining changes are in the log). Checkpoint versions must be non-decreasing across all checkpoint actions in the log.

2. **Non-file actions**: Non-file actions (`metaData`, `protocol`, `txn`, `domainMetadata`, `commitInfo`) are
   never stored in the metadata tree. A manifest commit's `checkpoint` action already carries the current `protocol`, `metaData`, `domainMetadata`, and `txn`s (see [Checkpoint Action](#checkpoint-action)), so a checkpoint-based reader needs nothing else to reconstruct the table state up to `checkpointMetadata.version`. When one of these values changes, the commit that changes it must write a *separate* top-level non-file action, following standard Delta commit semantics.

3. **Incorporates preceding commits**: Manifest commits must
   incorporate all preceding log commits (since the last checkpoint) into the new metadata tree.

### Standalone Checkpoint

Independently of commits, any writer can produce a standalone checkpoint file that references an existing metadata tree without producing a new one.

A standalone checkpoint uses the classic single-file checkpoint naming (`n.checkpoint.parquet`) and contains the checkpoint's contents as separate rows — the `contentRoot` action, the non-content actions, and the file actions since the root. V2 checkpoint naming (`n.checkpoint.u.parquet`) is not used: the V2 `sidecar` column has a different meaning that would conflict with the `sidecar` actions used here. It must reference an existing tree via `contentRoot` and must not produce a new root manifest, so its `contentRoot.version` is that existing tree's version and is less than or equal to `checkpointMetadata.version`. File actions (`add`, `remove`) after `contentRoot.version` (up to `checkpointMetadata.version`) are included inline in the checkpoint file (not in sidecars). This keeps standalone checkpoints cheap: any writer can produce one without the cost of building a new tree. The inline file actions are bounded: if the volume of pending file actions were large, the writer would produce a manifest commit instead.

## Manifest Deletion Vectors (MDVs)

MDVs reduce the write amplification: instead of rewriting a leaf manifest to remove a file, the root manifest records an MDV that marks positions in the leaf manifest that are not live.

MDVs are stored in `manifest_info.dv` on `DATA_MANIFEST` entries in the root manifest. See [Manifest Deletion Vectors](#manifest-deletion-vectors-mdvs) for field definitions and CDF bitmap semantics.

Example root manifest entry with MDV:

```
DATA_MANIFEST entry:
  content_type: 3 (DATA_MANIFEST)
  location: "metadata/leaf-m1.parquet"
  tracking:
    status: EXISTING
  manifest_info:
    dv: <bitmap marking positions 2, 17>
```

When reading a leaf manifest, readers must check the `DATA_MANIFEST` entry for a non-null `manifest_info.dv`. If present, deserialize the bitmap and skip entries at positions marked in it.

## Reader Requirements for Adaptive Metadata

When `adaptiveMetadata` is supported and active, readers must:
- Take the latest checkpoint to be the `checkpoint` action with the greatest `checkpointMetadata.version` (across manifest commits, standalone checkpoints, and `_last_checkpoint`), and use its `contentRoot` as the metadata tree. A later manifest commit that builds a newer tree supersedes an earlier standalone checkpoint that references an older tree.
- Read the root manifest at `contentRoot.path` and skip leaf-manifest entries marked in `manifest_info.dv` (see [Manifest Deletion Vectors](#manifest-deletion-vectors-mdvs)).
- Reconstruct the current table state by applying the commits after `checkpointMetadata.version` on top of the tree, following [Action Reconciliation](#action-reconciliation).
- Interpret `tightBounds`, `tightStats`, and timestamp bounds in file statistics according to [Per-file Statistics](#per-file-statistics) and [Stats Reconciliation](#stats-reconciliation).
- Read any `sidecar` entries referenced by the checkpoint to obtain the complete set of transaction identifiers and domain metadata (see [Checkpoint Action](#checkpoint-action)).
- Restore file metadata fields on `add` actions reconstructed from `DATA` entries (see [File Metadata Fields](#file-metadata-fields)).
- When using the cached leaf descriptors in `_last_checkpoint`, decode their binary values as described in [Binary Values in Cached Leaf Descriptors](#binary-values-in-cached-leaf-descriptors), and ignore the whole `leaves` field if any of them cannot be decoded (see [Last Checkpoint File](#last-checkpoint-file)).

## Writer Requirements for Adaptive Metadata

When `adaptiveMetadata` is supported and active, writers must:
- Choose a commit type based on operation size: a log commit for small changes, a manifest commit for large changes or when the compaction threshold is reached (see [Commit Types](#commit-types)).
- Maintain a two-level tree (root -> leaves) and not create nested manifest references.
- Record a `backReference` for every file read from the tree, and use the accumulated backreferences to build MDVs and re-add entries when producing a manifest commit (see [Backreferences](#backreferences) and [Manifest Deletion Vectors](#manifest-deletion-vectors-mdvs)).
- Populate manifest entries with partition values, content stats, deletion vectors, and tracking and sequence numbers (see [Content Entry Schema](#content-entry-schema) and [Row Tracking Compatibility](#row-tracking-compatibility)).
- Store file metadata fields in content stats, and preserve stats structs for unrecognized field IDs when rewriting `DATA` entries (see [File Metadata Fields](#file-metadata-fields)).
- Carry `amtPassthrough` on `add` and `remove` actions, preserving its fields as described in [Passthrough Fields](#passthrough-fields).
- When writing cached leaf descriptors to `_last_checkpoint`, encode their binary values as described in [Binary Values in Cached Leaf Descriptors](#binary-values-in-cached-leaf-descriptors), and omit `leaves` if any of them cannot be encoded (see [Last Checkpoint File](#last-checkpoint-file)).
- Materialize row-tracking and partition columns in data files, tagged with their Iceberg `field_id`s (see [Materialized Row Tracking Columns](#materialized-row-tracking-columns) and [Partition Values](#partition-values)).
- Assign field IDs to the nested `element` field of ArrayTypes and the nested `key` and `value` fields of MapTypes; ID allocation is the same as in [IcebergCompatV2](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2).
- Write timestamp columns in data files as `int64` `TIMESTAMP(MICROS)`, not `int96`, with `isAdjustedToUTC = true` for `timestamp` and `false` for `timestampNtz`.
- Write timestamp values in manifests as `int64` `TIMESTAMP(MICROS)`, not `int96`, with `isAdjustedToUTC = true` for `timestamp` and `false` for `timestampNtz`. This covers the `partition` tuple (field 102) and the `lower_bound` / `upper_bound` of [Content Stats](#content-stats) (field 146).
- Write `tightStats` and timestamp `minValues` and `maxValues` as described in [Per-file Statistics](#per-file-statistics) and [Stats Reconciliation](#stats-reconciliation), including the rules for legacy files and for converting between `add.stats` and `content_stats`.
- Resolve conflicts with commits that land concurrently, per [Conflict Resolution](#conflict-resolution).
- Include the `dataChange` field in the `commitInfo` action of every commit (see [Commit Provenance Information](#commit-provenance-information)).

### Manifest Commit Procedure

```
1. Read the previous checkpoint's metadata tree
2. Collect all log commits since previous checkpointMetadata.version
3. For removes and re-adds with backreferences:
   - Group by manifest path
   - Add each superseded position to the manifest_info.dv bitmap
     (cumulative; readers use it to skip invalidated entries)
   - Set a per-commit CDF tracking bitmap only for data changes:
     tracking.deleted_positions for a pure delete (remove with no
     paired add), tracking.replaced_positions for a DV update (remove
     + add). A stats backfill (add with no paired remove) is not a
     data change and sets neither.
   - For re-adds (DV update, or stats backfill), add the new DATA
     entry with the updated info
4. For adds from preceding log commits (versions <=
   checkpointMetadata.version): set status=EXISTING with explicit
   snapshot_id and sequence numbers. These files are already
   part of the table state.
5. For adds from the current commit (if any): set status=ADDED.
   Sequence numbers may be null (inherited from root).
6. For both (4) and (5):
   a. Convert partitionValues to partition struct
   b. Convert Delta stats JSON to content_stats struct
   c. Small number of adds: inline in root manifest
   d. Large number of adds: create new leaf manifest
7. Determine which leaf manifests need compaction
8. Write new leaf manifests (if any)
9. Write new root manifest
10. Write checkpoint action to Delta log
```

The `status` field reflects what changed in the commit that produces the tree, not the original Delta log commit. Files from preceding log commits must be marked `EXISTING`. Only files added in the current commit are marked `ADDED`.

## Conflict Resolution

When concurrent commits occur, conflict resolution depends on the commit types involved:

| Winner Commit | Candidate Commit | Resolution |
|---------------|------------------|------------|
| Log commit | Log commit | Standard Delta conflict resolution (rebase add/remove actions) |
| Log commit | Manifest commit | Candidate incorporates winner's changes, advances `checkpointMetadata.version` |
| Manifest commit | Log commit | Candidate recomputes backreferences against winner's new tree |
| Manifest commit | Manifest commit | Candidate fails and must retry with fresh read of winner's tree |

### Log + Log Conflict

Standard Delta conflict resolution applies. Both commits modify the Delta log directly, and the losing commit rebases its actions.

### Log + Manifest Conflict

If a log commit wins while a manifest commit is in progress:
1. The manifest commit reads the winning log commit
2. Incorporates the winner's changes into the new tree
3. Sets `checkpointMetadata.version` to the version after the winner
4. Proceeds with the manifest commit

### Manifest + Log Conflict

If a manifest commit wins while a log commit is in progress:
1. The log commit's backreferences are stale (referencing
   old tree positions). Files may have moved between manifests due to compaction in the winning tree.
2. On retry, the log commit must re-read the new tree
3. Recomputes backreferences for all removes and re-adds
4. Retries as either a log commit or a manifest commit

### Manifest + Manifest Conflict

Both commits attempt to write new trees simultaneously:
1. One commit wins (via Delta log atomicity)
2. The losing commit fails entirely
3. On retry, the loser reads the winner's new tree and
   recomputes backreferences (files may have moved)
4. May retry as either a log commit or a manifest commit

## Manifest Compaction

Over time, MDVs can accumulate, degrading read performance. Writers should periodically compact manifests to maintain read efficiency.

*Implementation recommendation*: Compact when the ratio of invalidated entries to total entries in a leaf manifest exceeds ~10%, or when explicitly requested (e.g., OPTIMIZE).

### Compaction Procedure

```
1. Identify DATA_MANIFEST entries with non-null manifest_info.dv
2. For each such entry:
   a. Read the leaf manifest entries
   b. Apply manifest_info.dv bitmap to filter out stale entries
   c. Write new leaf manifest with only live entries (status=EXISTING)
3. In new root manifest:
   - Reference new compacted leaf manifests (without manifest_info.dv)
   - Old leaf manifests are no longer referenced
```

## Catalog-Managed Tables

*Note: The CC protocol extensions in this section are independent of the adaptive metadata tree and apply to catalog-managed tables generally. They are included here because the metadata tree benefits significantly from catalog-level checkpoint tracking and inline commits.*

For catalog-managed tables, the commit coordination protocol is extended to support the metadata tree.

### Design Goals

- Avoid serial I/O of Delta logs and root manifest during reads and writes
- Support low-latency commits for small changes
- Enable parallel prefetching of content metadata

### CC Protocol Extensions

Two extensions to the CC protocol enable efficient metadata tree handling:

1. **Catalog stores latest checkpoint**: The catalog stores and returns
   the latest checkpoint in its response, enabling readers to immediately begin prefetching the root manifest in parallel with log replay.

2. **Inline commits**: Small commit payloads can be sent inline with
   the Commit API call, avoiding the need to write a staged Delta file. The size threshold is implementation-defined.

### CC Protocol Details

The core reader and writer requirements are the same as for file-system-based tables (see [Reader Requirements](#reader-requirements) and [Writer Requirements](#writer-requirements)). The catalog extensions optimize the I/O path:

- **GetCommits response**: Returns the latest checkpoint along
  with commits, enabling readers to immediately prefetch the root manifest in parallel with log replay.
- **Commit request**: Writers include the checkpoint block for
  manifest commits, allowing the catalog to track checkpoint state without parsing Delta files.
- **Inline commits**: Small payloads (under ~100KB) can be sent
  inline with the Commit API call, avoiding a staged Delta file write.

## Feature Enablement

When `adaptiveMetadata` is added to `readerFeatures` and `writerFeatures`, the required dependent features must also be present. Existing checkpoints remain valid. The first manifest commit after enablement produces the initial metadata tree.

## Feature Removal

When `adaptiveMetadata` is removed from the protocol, a traditional checkpoint must be produced from the current metadata tree state so that the table can be read without adaptiveMetadata support. The `add` actions in that checkpoint must carry the values restored from [file metadata fields](#file-metadata-fields). Manifest files that are no longer referenced may be cleaned up.

Readers that do not support `adaptiveMetadata` ignore `tightStats` and treat a missing `tightBounds` as `true`. Before the feature is removed, writers must therefore add `tightBounds` to the `stats` of every live file that has `tightStats` but no `tightBounds`, with the same value as `tightStats`. This includes the file actions of the traditional checkpoint. Writers may keep `tightStats` in those stats. Timestamp bounds of files with `tightStats` need no change: they are valid bounds, and a reader that compensates for millisecond truncation only widens them.

## Compatibility Notes

- **Existing readers**: Readers that do not support `adaptiveMetadata`
  will fail fast when encountering the feature in the protocol, as expected for reader features.

- **Iceberg interoperability**: This feature uses Iceberg V4's manifest
  format internally but does not enable Iceberg reader/writer access to the table. Iceberg interoperability [requires the separate `icebergNativeV4` feature](https://github.com/delta-io/delta/pull/7374/).

- **Cached leaf descriptors**: The binary encoding of `amtCheckpoint.leaves` in `_last_checkpoint` is versioned (see [Binary Values in Cached Leaf Descriptors](#binary-values-in-cached-leaf-descriptors)). A reader that does not support a value's format version ignores `leaves` and reads the root manifest, so cached descriptors written with a newer format version, or without a version, never change query results. Writers that expect readers which do not support format version 1 can omit `leaves`. Manifests and the `add` and `remove` actions in the log are not affected by this encoding.

# Appendix

> ***Add a new section to the [Appendix](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#appendix)***

## Binary Values in Cached Leaf Descriptors

JSON has no binary type, but the leaf descriptors cached in `_last_checkpoint` (see [Last Checkpoint File](#last-checkpoint-file)) carry binary values: encryption key metadata, [Mumbling bitmaps](https://iceberg.apache.org/mumbling-spec/) for MDVs and CDF tracking, and the bounds of binary columns. This section defines how those values are written as JSON strings. Each string starts with a format version, so a reader can tell how to decode it from the string alone, without inspecting its contents and before it has read the table's `protocol`. The text encoding is [Z85](https://rfc.zeromq.org/spec/32/), which is already used for deletion vectors and Variant statistics. Z85 encodes 4-byte groups, so the encoded bytes start with a length header that separates the value from the alignment padding; bitmaps and key metadata can end in zero bytes, so padding can't be detected from the value itself. Each value can optionally be compressed with [Zstandard](https://www.rfc-editor.org/rfc/rfc8878).

### Scope

Every value of Delta type Binary in an element of `amtCheckpoint.leaves`, at any nesting depth, is written as a JSON string in this encoding. This includes `key_metadata`, `tracking.deleted_positions`, `tracking.replaced_positions`, `manifest_info.dv`, and the `lower_bound` and `upper_bound` of binary columns in `content_stats`. Each value is encoded independently.

A missing or null field means the value is absent. A present empty byte array is encoded as a string like any other value, so the two cases remain distinct.

This encoding does not apply to binary values anywhere else. In particular, `amtPassthrough.key_metadata` on `add` and `remove` actions remains a base64-encoded string (see [Passthrough Fields](#passthrough-fields)), including in the actions of `amtCheckpoint.checkpoint`, and manifests store binary values in their Parquet representation.

### String Format

An encoded value is a string made of a format version, a colon (`:`), and an encoded body. Format version `1` is the only version defined. Its string starts with exactly `1:`. Other prefixes, such as `01:`, or strings without a colon, are not format version 1. The colon never appears in standard base64, so a base64 string is never mistaken for a versioned value. The body may itself contain colons; the format version is everything before the first one.

A new format version is needed for any change to the text encoding, the byte layout, or the compression algorithm.

### Format Version 1

The body is the Z85 encoding of the following bytes, called the *envelope*:

| Bytes | Content |
|-|-|
| 2 | Length header `L`: a signed 16-bit big-endian integer. |
| \|`L`\| | The *stored payload*. If `L` is 0 or greater, the stored payload is the value's bytes. If `L` is negative, the stored payload is the value's bytes compressed as described below. |
| 0 to 3 | Zero bytes, as few as needed to make the envelope length a multiple of 4. |

`L` ranges from -32767 to 32767; -32768 is invalid. The stored payload therefore has at most 32,767 bytes. The limit applies to the stored payload, not to the decompressed value. For a stored payload of `n` bytes, the encoded string has `2 + 5 × ceil((2 + n) / 4)` characters, including the `1:` prefix and excluding JSON quotation marks; the longest string has 40,967 characters.

A compressed stored payload is exactly one Zstandard frame, as defined in [RFC 8878](https://www.rfc-editor.org/rfc/rfc8878), with no dictionary and with the `Frame_Content_Size` field present. It contains no other frames and no trailing bytes. Decompressing it produces the value.

#### Writer Requirements for Format Version 1

Writers must:
- Write each value as `1:` followed by the Z85 encoding of its envelope.
- Set `L` to the length of the stored payload for a value stored uncompressed, and to minus that length for a compressed value.
- Write zero bytes as padding, with no more padding than needed.
- Store an empty value uncompressed, as `1:00000`.
- When compressing, write a frame as described above, with `Frame_Content_Size` equal to the length of the value.

Writers may choose for each value whether to compress it. Compression policy and level are up to the implementation.

If a value can't be stored in 32,767 bytes or fewer, writers must omit `leaves` rather than truncate any value or omit only some values or descriptors (see [Last Checkpoint File](#last-checkpoint-file)). If the writer writes the `checksum` field of `_last_checkpoint`, it computes the checksum over the fields as written, after omitting `leaves`.

#### Reader Requirements for Format Version 1

Readers must:
- Determine the format of each value from its prefix before decoding the body. This does not depend on the table's `protocol` or on the reader's own writer configuration.
- Accept both stored representations, uncompressed and compressed, whatever compression policy the reader uses when writing.
- Decode the value as exactly the stored payload (or its decompressed form), keeping any trailing zero bytes of the value and removing the padding.

A value is malformed if any of these hold:
- The body is not valid Z85: its length is not a multiple of 5, it contains a character outside the Z85 alphabet, or a 5-character group decodes to a number greater than 2<sup>32</sup> - 1.
- The envelope is shorter than 2 bytes, or `L` is -32768.
- The envelope length is not exactly `2 + |L|` rounded up to a multiple of 4, so that bytes are missing or extra.
- A padding byte is not zero.
- `L` is negative and the stored payload is not a single Zstandard frame as described above, lacks `Frame_Content_Size`, can't be decompressed, or decompresses to a length different from `Frame_Content_Size`.

Readers may also treat a compressed value as malformed if its `Frame_Content_Size` is greater than an implementation-defined limit.

A reader that finds a value that is malformed, has no format version, or has a format version the reader doesn't support must ignore the whole `leaves` field and read the leaf descriptors from the root manifest, as described in [Last Checkpoint File](#last-checkpoint-file). Ignoring `leaves` doesn't change how readers validate the `checksum` field of `_last_checkpoint`, which covers the file as written, or how they handle other errors in the file.

#### Examples

Valid values:

| Value (hex) | Encoded string | Envelope (hex) | Notes |
|-|-|-|-|
| (empty) | `1:00000` | `00 00 00 00` | `L` = 0, 2 padding bytes. |
| `01 02 03` | `1:00rl60@@r3` | `00 03 01 02 03 00 00 00` | `L` = 3, 3 padding bytes. |
| `01 00 00` | `1:00rl400000` | `00 03 01 00 00 00 00 00` | `L` = 3. The value's two trailing zero bytes are kept; the last three zero bytes are padding. |
| 64 zero bytes | `1:%l?wzfA01Umf0r000031Lk(u#` | `ff ef 28 b5 2f fd 20 40 45 00 00 10 00 00 01 00 93 00 16 00` | `L` = -17. The stored payload is a 17-byte Zstandard frame with `Frame_Content_Size` = 64. Stored uncompressed, the value would take 87 characters. Other compressors can produce a different valid string for the same value. |

Values that readers must not decode, and that make them ignore `leaves`:

| Encoded string | Reason |
|-|-|
| `0rrMe000000000000000` | No format version. This string is valid base64 and also valid Z85. |
| `00000` | No format version. |
| `1` | No colon. |
| `01:00000` | The format version is not exactly `1`. |
| `2:00000` | Unsupported format version. |
| `z85:00000` | Unsupported format version. |
| `1:0000` | The body length is not a multiple of 5. |
| `1:0000000000` | The envelope is 8 bytes, but `L` = 0 needs 4. |
| `1:00001` | The padding byte is not zero (envelope `00 00 00 01`). |
| `1:Fb/MH` | `L` = -32768 (envelope `80 00 00 00`). |

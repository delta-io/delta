<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
# Delta Transaction Log Protocol

- [Overview](#overview)
- [Delta Table Specification](#delta-table-specification)
  - [File Types](#file-types)
    - [Data Files](#data-files)
    - [Deletion Vector Files](#deletion-vector-files)
    - [Change Data Files](#change-data-files)
    - [Delta Log Entries](#delta-log-entries)
    - [Checkpoints](#checkpoints)
      - [Sidecar Files](#sidecar-files)
    - [Log Compaction Files](#log-compaction-files)
    - [Last Checkpoint File](#last-checkpoint-file)
    - [Version Checksum File](#version-checksum-file)
      - [File Size Histogram Schema](#file-size-histogram-schema)
  - [Actions](#actions)
    - [Change Metadata](#change-metadata)
      - [Format Specification](#format-specification)
    - [Add File and Remove File](#add-file-and-remove-file)
    - [Add CDC File](#add-cdc-file)
      - [Writer Requirements for AddCDCFile](#writer-requirements-for-addcdcfile)
      - [Reader Requirements for AddCDCFile](#reader-requirements-for-addcdcfile)
    - [Transaction Identifiers](#transaction-identifiers)
    - [Protocol Evolution](#protocol-evolution)
    - [Commit Provenance Information](#commit-provenance-information)
    - [Domain Metadata](#domain-metadata)
      - [Reader Requirements for Domain Metadata](#reader-requirements-for-domain-metadata)
      - [Writer Requirements for Domain Metadata](#writer-requirements-for-domain-metadata)
    - [Sidecar File Information](#sidecar-file-information)
      - [Checkpoint Metadata](#checkpoint-metadata)
- [Action Reconciliation](#action-reconciliation)
- [Table Features](#table-features)
  - [Table Features for New and Existing Tables](#table-features-for-new-and-existing-tables)
  - [Supported Features](#supported-features)
  - [Active Features](#active-features)
- [Column Mapping](#column-mapping)
  - [Writer Requirements for Column Mapping](#writer-requirements-for-column-mapping)
  - [Reader Requirements for Column Mapping](#reader-requirements-for-column-mapping)
- [Deletion Vectors](#deletion-vectors)
  - [Deletion Vector Descriptor Schema](#deletion-vector-descriptor-schema)
    - [Derived Fields](#derived-fields)
    - [JSON Example 1 — On Disk with Relative Path (with Random Prefix)](#json-example-1--on-disk-with-relative-path-with-random-prefix)
    - [JSON Example 2 — On Disk with Absolute Path](#json-example-2--on-disk-with-absolute-path)
    - [JSON Example 3 — Inline](#json-example-3--inline)
  - [Reader Requirements for Deletion Vectors](#reader-requirements-for-deletion-vectors)
  - [Writer Requirement for Deletion Vectors](#writer-requirement-for-deletion-vectors)
- [Iceberg Compatibility V1](#iceberg-compatibility-v1)
  - [Writer Requirements for IcebergCompatV1](#writer-requirements-for-icebergcompatv1)
- [Iceberg Compatibility V2](#iceberg-compatibility-v2)
  - [Writer Requirement for IcebergCompatV2](#iceberg-compatibility-v2)
- [Timestamp without timezone (TimestampNtz)](#timestamp-without-timezone-timestampntz)
- [V2 Checkpoint Table Feature](#v2-checkpoint-table-feature)
- [Row Tracking](#row-tracking)
  - [Row IDs](#row-ids)
  - [Row Commit Versions](#row-commit-versions)
  - [Reader Requirements for Row Tracking](#reader-requirements-for-row-tracking)
  - [Writer Requirements for Row Tracking](#writer-requirements-for-row-tracking)
- [VACUUM Protocol Check](#vacuum-protocol-check)
  - [Writer Requirements for Vacuum Protocol Check](#writer-requirements-for-vacuum-protocol-check)
  - [Reader Requirements for Vacuum Protocol Check](#reader-requirements-for-vacuum-protocol-check)
- [Clustered Table](#clustered-table)
  - [Writer Requirements for Clustered Table](#writer-requirements-for-clustered-table)
- [Variant Data Type](#variant-data-type)
  - [Variant data in Parquet](#variant-data-in-parquet)
  - [Writer Requirements for Variant Type](#writer-requirements-for-variant-type)
  - [Reader Requirements for Variant Data Type](#reader-requirements-for-variant-data-type)
  - [Compatibility with other Delta Features](#compatibility-with-other-delta-features)
- [Variant Shredding](#variant-shredding)
  - [Shredded Variant data in Parquet](#shredded-variant-data-in-parquet)
  - [Writer Requirements for Variant Shredding](#writer-requirements-for-variant-shredding)
  - [Reader Requirements for Variant Shredding](#reader-requirements-for-variant-shredding)
- [Catalog-managed tables](#catalog-managed-tables)
  - [Terminology: Commits](#terminology-commits)
  - [Terminology: Delta Client](#terminology-delta-client)
  - [Terminology: Catalogs](#terminology-catalogs)
  - [Catalog Responsibilities](#catalog-responsibilities)
  - [Reading Catalog-managed Tables](#reading-catalog-managed-tables)
  - [Commit Protocol](#commit-protocol)
  - [Getting Ratified Commits from the Catalog](#getting-ratified-commits-from-the-catalog)
  - [Publishing Commits](#publishing-commits)
  - [Maintenance Operations on Catalog-managed Tables](#maintenance-operations-on-catalog-managed-tables)
  - [Creating and Dropping Catalog-managed Tables](#creating-and-dropping-catalog-managed-tables)
  - [Catalog-managed Table Enablement](#catalog-managed-table-enablement)
  - [Writer Requirements for Catalog-managed tables](#writer-requirements-for-catalog-managed-tables)
  - [Reader Requirements for Catalog-managed tables](#reader-requirements-for-catalog-managed-tables)
  - [Table Discovery](#table-discovery)
  - [Sample Catalog Client API](#sample-catalog-client-api)
- [Additional Requirements for Writers](#additional-requirements-for-writers)
  - [Creation of New Log Entries](#creation-of-new-log-entries)
  - [Consistency Between Table Metadata and Data Files](#consistency-between-table-metadata-and-data-files)
  - [Delta Log Entries](#delta-log-entries-1)
  - [Checkpoints](#checkpoints-1)
    - [Checkpoint Specs](#checkpoint-specs)
      - [V2 Spec](#v2-spec)
      - [V1 Spec](#v1-spec)
    - [Checkpoint Naming Scheme](#checkpoint-naming-scheme)
      - [UUID-named checkpoint](#uuid-named-checkpoint)
      - [Classic checkpoint](#classic-checkpoint)
      - [Multi-part checkpoint](#multi-part-checkpoint)
        - [Problems with multi-part checkpoints](#problems-with-multi-part-checkpoints)
    - [Handling Backward compatibility while moving to UUID-named v2 Checkpoints](#handling-backward-compatibility-while-moving-to-uuid-named-v2-checkpoints)
    - [Allowed combinations for `checkpoint spec` <-> `checkpoint file naming`](#allowed-combinations-for-checkpoint-spec---checkpoint-file-naming)
    - [Metadata Cleanup](#metadata-cleanup)
  - [Data Files](#data-files-1)
  - [Append-only Tables](#append-only-tables)
  - [Column Invariants](#column-invariants)
  - [CHECK Constraints](#check-constraints)
  - [Generated Columns](#generated-columns)
  - [Default Columns](#default-columns)
  - [Identity Columns](#identity-columns)
  - [Materialize Partition Columns](#materialize-partition-columns)
  - [Writer Version Requirements](#writer-version-requirements)
- [Requirements for Readers](#requirements-for-readers)
  - [Reader Version Requirements](#reader-version-requirements)
- [Table Properties](#table-properties)
- [Appendix](#appendix)
  - [Valid Feature Names in Table Features](#valid-feature-names-in-table-features)
  - [Deletion Vector Format](#deletion-vector-format)
    - [Deletion Vector File Storage Format](#deletion-vector-file-storage-format)
  - [Per-file Statistics](#per-file-statistics)
    - [Statistics for Variant Columns](#statistics-for-variant-columns)
  - [Partition Value Serialization](#partition-value-serialization)
  - [Schema Serialization Format](#schema-serialization-format)
    - [Primitive Types](#primitive-types)
      - [Character Type Declarations](#character-type-declarations)
      - [Void Type](#void-type)
    - [Struct Type](#struct-type)
    - [Struct Field](#struct-field)
    - [Array Type](#array-type)
    - [Map Type](#map-type)
    - [Variant Type](#variant-type)
    - [Column Metadata](#column-metadata)
    - [Example](#example)
  - [Checkpoint Schema](#checkpoint-schema)
  - [Last Checkpoint File Schema](#last-checkpoint-file-schema)
    - [JSON checksum](#json-checksum)
      - [How to URL encode keys and string values](#how-to-url-encode-keys-and-string-values)
  - [Delta Data Type to Parquet Type Mappings](#delta-data-type-to-parquet-type-mappings)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Overview
This document is a specification for the Delta Transaction Protocol, which brings [ACID](https://en.wikipedia.org/wiki/ACID) properties to large collections of data, stored as files, in a distributed file system or object store. The protocol was designed with the following goals in mind:

- **Serializable ACID Writes** - multiple writers can concurrently modify a Delta table while maintaining ACID semantics.
- **Snapshot Isolation for Reads** - readers can read a consistent snapshot of a Delta table, even in the face of concurrent writes.
- **Scalability to billions of partitions or files** - queries against a Delta table can be planned on a single machine or in parallel.
- **Self describing** - all metadata for a Delta table is stored alongside the data. This design eliminates the need to maintain a separate metastore just to read the data and also allows static tables to be copied or moved using standard filesystem tools.
- **Support for incremental processing** - readers can tail the Delta log to determine what data has been added in a given period of time, allowing for efficient streaming.

Delta's transactions are implemented using multi-version concurrency control (MVCC).
As a table changes, Delta's MVCC algorithm keeps multiple copies of the data around rather than immediately replacing files that contain records that are being updated or removed.

Readers of the table ensure that they only see one consistent _snapshot_ of a table at time by using the _transaction log_ to selectively choose which _data files_ to process.

Writers modify the table in two phases:
First, they optimistically write out new data files or updated copies of existing ones.
Then, they _commit_, creating the latest _atomic version_ of the table by adding a new entry to the log.
In this log entry they record which data files to logically add and remove, along with changes to other metadata about the table.

Data files that are no longer present in the latest version of the table can be lazily deleted by the vacuum command after a user-specified retention period (default 7 days).

# Delta Table Specification
A table has a single serial history of atomic versions, which are named using contiguous, monotonically-increasing integers.
The state of a table at a given version is called a _snapshot_ and is defined by the following properties:
 - **Delta log protocol** consists of two **protocol versions**, and if applicable, corresponding **table features**, that are required to correctly read or write the table
   - **Reader features** only exists when Reader Version is 3
   - **Writer features** only exists when Writer Version is 7
 - **Metadata** of the table (e.g., the schema, a unique identifier, partition columns, and other configuration properties)
 - **Set of files** present in the table, along with metadata about those files
 - **Set of tombstones** for files that were recently deleted
 - **Set of applications-specific transactions** that have been successfully committed to the table

## File Types
A Delta table is stored within a directory and is composed of the following different types of files.

Here is an example of a Delta table with four entries in the commit log, stored in the directory `mytable`.
```
/mytable/_delta_log/00000000000000000042.json
/mytable/_delta_log/00000000000000000042.checkpoint.parquet
/mytable/_delta_log/00000000000000000043.json
/mytable/_delta_log/00000000000000000044.json
/mytable/_delta_log/00000000000000000045.json
/mytable/_delta_log/_last_checkpoint
/mytable/_change_data/cdc-00000-924d9ac7-21a9-4121-b067-a0a6517aa8ed.c000.snappy.parquet
/mytable/part-00000-3935a07c-416b-4344-ad97-2a38342ee2fc.c000.snappy.parquet
/mytable/deletion_vector-0c6cbaaf-5e04-4c9d-8959-1088814f58ef.bin
```

This example represents a table after [metadata cleanup](#metadata-cleanup) has removed older log entries. The checkpoint at version 42 contains the complete table state, while versions 43-45 are subsequent commits. Each file type is described in the sections below.

### Data Files
Data files can be stored in the root directory of the table or in any non-hidden subdirectory (i.e., one whose name does not start with an `_`).
By default, the reference implementation stores data files in directories that are named based on the partition values for data in that file (i.e. `part1=value1/part2=value2/...`).
This directory format is only used to follow existing conventions and is not required by the protocol.
Actual partition values for a file must be read from the transaction log.

### Deletion Vector Files
Deletion Vector (DV) files are stored in the root directory of the table alongside the data files. A DV file contains one or more serialised DV, each describing the set of *invalidated* (or "soft deleted") rows for a particular data file it is associated with.
For data with partition values, DV files are *not* kept in the same directory hierarchy as data files, as each one can contain DVs for files from multiple partitions.
DV files store DVs in a [binary format](#deletion-vector-format).

### Change Data Files
Change data files are stored in a directory at the root of the table named `_change_data`, and represent the changes for the table version they are in. For data with partition values, it is recommended that the change data files are stored within the `_change_data` directory in their respective partitions (i.e. `_change_data/part1=value1/...`). Writers can _optionally_ produce these change data files as a consequence of operations that change underlying data, like `UPDATE`, `DELETE`, and `MERGE` operations to a Delta Lake table. If an operation only adds new data or removes existing data without updating any existing rows, a writer can write only data files and commit them in `add` or `remove` actions without duplicating the data into change data files. When available, change data readers should use the change data files instead of computing changes from the underlying data files.

In addition to the data columns, change data files contain additional columns that identify the type of change event:

Field Name | Data Type | Description
-|-|-
_change_type|`String`| `insert`, `update_preimage` , `update_postimage`, `delete` __(1)__

__(1)__ `preimage` is the value before the update, `postimage` is the value after the update.

### Delta Log Entries

Delta Log Entries, also known as Delta files, are JSON files stored in the `_delta_log`
directory at the root of the table. Together with checkpoints, they make up the log of all changes
that have occurred to a table. Delta files are the unit of atomicity for a table, and are named
using the next available version number, zero-padded to 20 digits.

For example:

```
./_delta_log/00000000000000000000.json
```

Delta files use newline-delimited JSON format, where every action is stored as a single-line
JSON document. A Delta file, corresponding to version `v`, contains an atomic set of
[_actions_](#actions) that should be applied to the previous table state corresponding to version
`v-1`, in order to construct the `v`th snapshot of the table. An action changes one aspect of the
table's state, for example, adding or removing a file.

**Note:** If the [catalogManaged table feature](#catalog-managed-tables) is enabled on the table,
recently [ratified commits](#ratified-commit) may not yet be published to the `_delta_log` directory as normal Delta
files - they may be stored directly by the catalog or reside in the `_delta_log/_staged_commits`
directory. Delta clients must contact the table's managing catalog in order to find the information
about these [ratified, potentially-unpublished commits](#publishing-commits).

The `_delta_log/_staged_commits` directory is the staging area for [staged](#staged-commit)
commits. Delta files in this directory have a UUID embedded into them and follow the pattern
`<version>.<uuid>.json`, where the version corresponds to the proposed commit version, zero-padded
to 20 digits.

For example:

```
./_delta_log/_staged_commits/00000000000000000000.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json
./_delta_log/_staged_commits/00000000000000000001.7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.json
./_delta_log/_staged_commits/00000000000000000001.016ae953-37a9-438e-8683-9a9a4a79a395.json
./_delta_log/_staged_commits/00000000000000000002.3ae45b72-24e1-865a-a211-34987ae02f2a.json
```

NOTE: The (proposed) version number of a staged commit is authoritative - file
`00000000000000000100.<uuid>.json` always corresponds to a commit attempt for version 100. Besides
simplifying implementations, it also acknowledges the fact that commit files cannot safely be reused
for multiple commit attempts. For example, resolving conflicts in a table with [row
tracking](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#row-tracking) enabled requires
rewriting all file actions to update their `baseRowId` field.

The [catalog](#terminology-catalogs) is the source of truth about which staged commit files in
the `_delta_log/_staged_commits` directory correspond to ratified versions, and Delta clients should
not attempt to directly interpret the contents of that directory. Refer to
[catalog-managed tables](#catalog-managed-tables) for more details.

### Checkpoints
Checkpoints are also stored in the `_delta_log` directory, and can be created at any time, for any committed version of the table.
For performance reasons, readers should prefer to use the newest complete checkpoint possible.
For time travel, the checkpoint used must not be newer than the time travel version.

A checkpoint contains the complete replay of all actions, up to and including the checkpointed table version, with invalid actions removed.
Invalid actions are those that have been canceled out by subsequent ones (for example removing a file that has been added), using the [rules for reconciliation](#Action-Reconciliation).
In addition to above, checkpoint also contains the [_remove tombstones_](#add-file-and-remove-file) until they are expired.
Checkpoints allow readers to short-cut the cost of reading the log up-to a given point in order to reconstruct a snapshot, and they also allow [Metadata cleanup](#metadata-cleanup) to delete expired JSON Delta log entries.

Readers SHOULD NOT make any assumptions about the existence or frequency of checkpoints, with one exception:
[Metadata cleanup](#metadata-cleanup) MUST provide a checkpoint for the oldest kept table version, to cover all deleted [Delta log entries](#delta-log-entries).
That said, writers are encouraged to checkpoint reasonably frequently, so that readers do not pay excessive log replay costs due to reading large numbers of delta files.

The checkpoint file name is based on the version of the table that the checkpoint contains.

Delta supports three kinds of checkpoints:

1. UUID-named Checkpoints: These follow [V2 spec](#v2-spec) which uses the following file name: `n.checkpoint.u.{json/parquet}`, where `u` is a UUID and `n` is the
snapshot version that this checkpoint represents. Here `n` must be zero padded to have length 20. The UUID-named V2 Checkpoint may be in json or parquet format, and references zero or more checkpoint sidecars
in the `_delta_log/_sidecars` directory. A checkpoint sidecar is a uniquely-named parquet file: `{unique}.parquet` where `unique` is some unique
string such as a UUID.

For example:

```
00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json
_sidecars/3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet
_sidecars/016ae953-37a9-438e-8683-9a9a4a79a395.parquet
_sidecars/7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.parquet
```

2. A [classic checkpoint](#classic-checkpoint) for version `n` of the table consists of a file named `n.checkpoint.parquet`. Here `n` must be zero padded to have length 20.
These could follow either [V1 spec](#v1-spec) or [V2 spec](#v2-spec).
For example:

```
00000000000000000010.checkpoint.parquet
```


3. A [multi-part checkpoint](#multi-part-checkpoint) for version `n` consists of `p` "part" files (`p > 1`), where
part `o` of `p` is named `n.checkpoint.o.p.parquet`. Here `n` must be zero padded to have length 20, while `o` and `p` must be zero padded to have length 10. These are always [V1 checkpoints](#v1-spec).
For example:

```
00000000000000000010.checkpoint.0000000001.0000000003.parquet
00000000000000000010.checkpoint.0000000002.0000000003.parquet
00000000000000000010.checkpoint.0000000003.0000000003.parquet
```

A writer can choose to write checkpoints with following constraints:
- Writers are always allowed create a [classic checkpoint](#classic-checkpoint) following [v1 spec](#v1-spec).
- Writers are forbidden to create [multi-part checkpoints](#multi-part-checkpoint) if [v2 checkpoints](#v2-checkpoint-table-feature) are enabled.
- Writers are allowed to create v2 spec checkpoints (either [classic](#classic-checkpoint) or [uuid-named](#uuid-named-checkpoint)) if [v2 checkpoint table feature](#v2-checkpoint-table-feature) is enabled.

Multi-part checkpoints are [deprecated](#problems-with-multi-part-checkpoints), and writers should avoid creating them. Use uuid-named [V2 spec](#v2-spec) checkpoints instead of these.

Multiple checkpoints could exist for the same table version, e.g. if two clients race to create checkpoints at the same time, but with different formats.
In such cases, a client can choose which checkpoint to use.

Because a multi-part checkpoint cannot be created atomically (e.g. vulnerable to slow and/or failed writes), readers must ignore multi-part checkpoints with missing parts.

Checkpoints for a given version must only be created after the associated delta file has been successfully written.

#### Sidecar Files

A sidecar file contains file actions. These files are in parquet format and they must have unique names.
These are then [linked](#sidecar-file-information) to checkpoints. Refer to [V2 checkpoint spec](#v2-spec)
for more detail. The sidecar files can have only [add file and remove file](#Add-File-and-Remove-File) entries
as of now. The add and remove file actions are stored as their individual columns in parquet as struct fields.

These files reside in the `_delta_log/_sidecars` directory.

### Log Compaction Files

Log compaction files reside in the `_delta_log` directory. A log compaction
file from a start version `x` to an end version `y` (`y` must be _greater_ than `x`)
will have the following name:
`<x>.<y>.compacted.json`. This contains the aggregated
actions for commit range `[x, y]`. Similar to commits, each row in the log
compaction file represents an [action](#actions).
The commit files for a given range are created by doing [Action Reconciliation](#action-reconciliation)
of the corresponding commits.
Instead of reading the individual commit files in range `[x, y]`, an implementation could choose to read
the log compaction file `<x>.<y>.compacted.json` to speed up the snapshot construction.

Example:
Suppose we have `00000000000000000004.json` as:
```
{"commitInfo":{...}}
{"add":{"path":"f2",...}}
{"remove":{"path":"f1",...}}
```
`00000000000000000005.json` as:
```
{"commitInfo":{...}}
{"add":{"path":"f3",...}}
{"add":{"path":"f4",...}}
{"txn":{"appId":"3ae45b72-24e1-865a-a211-34987ae02f2a","version":4389}}
```
`00000000000000000006.json` as:
```
{"commitInfo":{...}}
{"remove":{"path":"f3",...}}
{"txn":{"appId":"3ae45b72-24e1-865a-a211-34987ae02f2a","version":4390}}
```

Then `00000000000000000004.00000000000000000006.compacted.json` will have the following content:
```
{"add":{"path":"f2",...}}
{"add":{"path":"f4",...}}
{"remove":{"path":"f1",...}}
{"remove":{"path":"f3",...}}
{"txn":{"appId":"3ae45b72-24e1-865a-a211-34987ae02f2a","version":4390}}
```

Writers:
- Can optionally produce log compactions for any given commit range

Readers:
- Can optionally consume log compactions, if available
- The compaction replaces the corresponding commits during action reconciliation

### Last Checkpoint File
The Delta transaction log will often contain many (e.g. 10,000+) files.
Listing such a large directory can be prohibitively expensive.
The last checkpoint file can help reduce the cost of constructing the latest snapshot of the table by providing a pointer to near the end of the log.

Rather than list the entire directory, readers can locate a recent checkpoint by looking at the `_delta_log/_last_checkpoint` file.
Due to the zero-padded encoding of the files in the log, the version id of this recent checkpoint can be used on storage systems that support lexicographically-sorted, paginated directory listing to enumerate any delta files or newer checkpoints that comprise more recent versions of the table.

### Version Checksum File

The Delta transaction log must remain an append-only log. To enable the detection of non-compliant modifications to Delta files, writers can optionally emit an auxiliary file with every commit, which contains important information about the state of the table as of that version. This file is referred to as the **Version Checksum** and can be used to validate the integrity of the table.

### Version Checksum File Schema

A Version Checksum file must have the following properties:
- Be named `{version}.crc` where `version` is zero-padded to 20 digits (e.g., `00000000000000000001.crc`)
- Be stored directly in the `_delta_log` directory alongside Delta log files
- Contain exactly one JSON object with the following schema:

Field Name | Data Type | Description | optional/required
-|-|-|-
txnId | String | A unique identifier for the transaction that produced this commit. | optional
tableSizeBytes | Long | Total size of the table in bytes, calculated as the sum of the `size` field of all live `add` actions. | required
numFiles | Long | Number of live `add` actions in this table version after Action Reconciliation. | required
numMetadata | Long | Number of `metaData` actions. Must be 1. | required
numProtocol | Long | Number of `protocol` actions. Must be 1. | required
inCommitTimestampOpt | Long | The in-commit timestamp of this version. Present if and only if [In-Commit Timestamps](#in-commit-timestamps) are enabled. | optional
setTransactions | Array[`txn`] | Live [Transaction Identifier](#transaction-identifiers) actions at this version. | optional
domainMetadata | Array[`domainMetadata`] | Live [Domain Metadata](#domain-metadata) actions at this version, excluding tombstones. | optional
metadata | Metadata | The table [metadata](#change-metadata) at this version. | required
protocol | Protocol | The table [protocol](#protocol-evolution) at this version. | required
fileSizeHistogram | FileSizeHistogram | Size distribution information of files remaining after [Action Reconciliation](#action-reconciliation). See [FileSizeHistogram](#file-size-histogram-schema) for more details. | optional
allFiles | Array[`add`] | All live [Add File](#add-file-and-remove-file) actions at this version. | optional
numDeletedRecordsOpt | Long | Number of records deleted through Deletion Vectors in this table version. | optional
numDeletionVectorsOpt | Long | Number of Deletion Vectors active in this table version. | optional
deletedRecordCountsHistogramOpt | DeletedRecordCountsHistogram | Distribution of deleted record counts across files. See [this](#deleted-record-counts-histogram-schema) section for more details. | optional

##### File Size Histogram Schema

The `FileSizeHistogram` object represents a histogram tracking file counts and total bytes across different size ranges. It has the following schema:

Field Name | Data Type | Description | optional/required
-|-|-|-
sortedBinBoundaries | Array[Long] | A sorted array of bin boundaries where each element represents the start of a bin (inclusive) and the next element represents the end of the bin (exclusive). The first element must be 0. | required
fileCounts | Array[Long] | Count of files in each bin. Length must match `sortedBinBoundaries`. | required
totalBytes | Array[Long] | Total bytes of files in each bin. Length must match `sortedBinBoundaries`. | required

Each index `i` in these arrays corresponds to a size range from `sortedBinBoundaries[i]` (inclusive) up to but not including `sortedBinBoundaries[i+1]`. The last bin ends at positive infinity. For example, given boundaries `[0, 1024, 4096]`:
- Bin 0 contains files of size [0, 1024) bytes
- Bin 1 contains files of size [1024, 4096) bytes
- Bin 2 contains files of size [4096, ∞) bytes

The arrays `fileCounts` and `totalBytes` store the number of files and their total size respectively that fall into each bin. This data structure enables efficient analysis of file size distributions in Delta tables.

### Deleted Record Counts Histogram Schema

The `DeletedRecordCountsHistogram` object represents a histogram tracking the distribution of deleted record counts across files in the table. Each bin in the histogram represents a range of deletion counts and stores the number of files having that many deleted records.

Field Name | Data Type | Description | optional/required
-|-|-|-
deletedRecordCounts | Array[Long] | Array of size 10 where each element represents the count of files falling into a specific deletion count range. | required

The histogram bins correspond to the following ranges:
- Bin 0: [0, 0] (files with no deletions)
- Bin 1: [1, 9] (files with 1-9 deleted records)
- Bin 2: [10, 99] (files with 10-99 deleted records)
- Bin 3: [100, 999] (files with 100-999 deleted records) 
- Bin 4: [1000, 9999] (files with 1,000-9,999 deleted records)
- Bin 5: [10000, 99999] (files with 10,000-99,999 deleted records)
- Bin 6: [100000, 999999] (files with 100,000-999,999 deleted records)
- Bin 7: [1000000, 9999999] (files with 1,000,000-9,999,999 deleted records)
- Bin 8: [10000000, 2147483646] (files with 10,000,000 to 2147483646 (i.e. Int.MaxValue-1 in Java) deleted records)
- Bin 9: [2147483647, ∞) (files with 2147483647 or more deleted records)

This histogram allows analyzing the distribution of deleted records across files in a Delta table, which can be useful for monitoring and optimizing deletion patterns.

#### State Validation

Readers can validate table state integrity at a particular version by:
1. Reading the Version Checksum file for that version
2. Independently computing the same metrics by performing [Action Reconciliation](#action-reconciliation) on the table state
3. Comparing the computed values against those recorded in the Version Checksum

If any discrepancy is found between computed and recorded values, the table state at that version should be considered potentially corrupted.

### Writer Requirements

- Writers SHOULD produce a Version Checksum file for each commit
- Writers MUST ensure all metrics in the Version Checksum accurately reflect table state after Action Reconciliation
- Writers MUST write the Version Checksum file only after successfully writing the corresponding Delta log entry
- Writers MUST NOT overwrite existing Version Checksum files

### Reader Requirements

- Readers MAY use Version Checksums to validate table state integrity
- If performing validation, readers SHOULD verify all required fields match computed values
- If validation fails, readers SHOULD surface the discrepancy to users via error messaging
- Readers MUST continue functioning if Version Checksum files are missing


## Actions
Actions modify the state of the table and they are stored both in delta files and in checkpoints.
This section lists the space of available actions as well as their schema.

### Change Metadata
The `metaData` action changes the current metadata of the table.
The first version of a table must contain a `metaData` action.
Subsequent` metaData` actions completely overwrite the current metadata of the table.

There can be at most one metadata action in a given version of the table.

Every metadata action **must** include required fields at a minimum.

The schema of the `metaData` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
id|`GUID`|Unique identifier for this table | required
name|`String`| User-provided identifier for this table | optional
description|`String`| User-provided description for this table | optional
format|[Format Struct](#Format-Specification)| Specification of the encoding for the files stored in the table | required
schemaString|[Schema Struct](#Schema-Serialization-Format)| Schema of the table | required
partitionColumns|`Array[String]`| An array containing the names of columns by which the data should be partitioned | required
createdTime|`Option[Long]`| The time when this metadata action is created, in milliseconds since the Unix epoch | optional
configuration|`Map[String, String]`| A map containing configuration options for the metadata action | required

#### Format Specification
Field Name | Data Type | Description
-|-|-
provider|`String`|Name of the encoding for files in this table
options|`Map[String, String]`|A map containing configuration options for the format

In the reference implementation, the provider field is used to instantiate a Spark SQL [`FileFormat`](https://github.com/apache/spark/blob/master/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormat.scala). As of Spark 2.4.3 there is built-in `FileFormat` support for `parquet`, `csv`, `orc`, `json`, and `text`.

As of Delta Lake 0.3.0, user-facing APIs only allow the creation of tables where `format = 'parquet'` and `options = {}`. Support for reading other formats is present both for legacy reasons and to enable possible support for other formats in the future (See [#87](https://github.com/delta-io/delta/issues/87)).

The following is an example `metaData` action:
```json
{
  "metaData":{
    "id":"af23c9d7-fff1-4a5a-a2c8-55c59bd782aa",
    "format":{"provider":"parquet","options":{}},
    "schemaString":"...",
    "partitionColumns":[],
    "configuration":{
      "appendOnly": "true"
    }
  }
}
```

<!-- TODO: forward references configuration options -->

### Add File and Remove File
The `add` and `remove` actions are used to modify the data in a table by adding or removing individual _logical files_ respectively.

Every _logical file_ of the table is represented by a path to a data file, combined with an optional Deletion Vector (DV) that indicates which rows of the data file are no longer in the table. Deletion Vectors are an optional feature, see their [reader requirements](#deletion-vectors) for details.

When an `add` action is encountered for a logical file that is already present in the table, statistics and other information from the latest version should replace that from any previous version.
The primary key for the entry of a logical file in the set of files is a tuple of the data file's `path` and a unique id describing the DV. If no DV is part of this logical file, then its primary key is `(path, NULL)` instead.

The `remove` action includes a timestamp that indicates when the removal occurred.
Physical deletion of physical files can happen lazily after some user-specified expiration time threshold.
This delay allows concurrent readers to continue to execute against a stale snapshot of the data.
A `remove` action should remain in the state of the table as a _tombstone_ until it has expired.
A tombstone expires when *current time* (according to the node performing the cleanup) exceeds the expiration threshold added to the `remove` action timestamp.

In the following statements, `dvId` can refer to either the unique id of a specific Deletion Vector (`deletionVector.uniqueId`) or to `NULL`, indicating that no rows are invalidated. Since actions within a given Delta commit are not guaranteed to be applied in order, a **valid** version is restricted to contain at most one file action *of the same type* (i.e. `add`/`remove`) for any one combination of `path` and `dvId`. Moreover, for simplicity it is required that there is at most one file action of the same type for any `path` (regardless of `dvId`).
That means specifically that for any commit…

 - it is **legal** for the same `path` to occur in an `add` action and a `remove` action, but with two different `dvId`s.
 - it is **legal** for the same `path` to be added and/or removed and also occur in a `cdc` action.
 - it is **illegal** for the same `path` to occur twice with different `dvId`s within each set of `add` or `remove` actions.
 - it is **illegal** for a `path` to occur in an `add` action that already occurs with a different `dvId` in the list of `add` actions from the snapshot of the version immediately preceeding the commit, unless the commit also contains a remove for the later combination.
 - it is **legal** to commit an existing `path` and `dvId` combination again (this allows metadata updates).

The `dataChange` flag on either an `add` or a `remove` can be set to `false` to indicate that an action when combined with other actions in the same atomic version only rearranges existing data or adds new statistics.
For example, streaming queries that are tailing the transaction log can use this flag to skip actions that would not affect the final results.
Note: All `add` and `remove` actions in a commit must have the same value for `dataChange`, i.e. either all of them must have `true` or all of them must have `false`. A single commit cannot mix `add` and `remove` actions with `dataChange=true` and `dataChange=false`.

The schema of the `add` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
path| String | A relative path to a data file from the root of the table or an absolute path to a file that should be added to the table. The path is a URI as specified by [RFC 2396 URI Generic Syntax](https://www.ietf.org/rfc/rfc2396.txt), which needs to be decoded to get the data file path. | required
partitionValues| Map[String, String] | A map from partition column to value for this logical file. See also [Partition Value Serialization](#Partition-Value-Serialization) | required
size| Long | The size of this data file in bytes | required
modificationTime | Long | The time this logical file was created, as milliseconds since the epoch | required
dataChange | Boolean | When `false` the logical file must already be present in the table or the records in the added file must be contained in one or more `remove` actions in the same version | required
stats | [Statistics Struct](#Per-file-Statistics) | Contains statistics (e.g., count, min/max values for columns) about the data in this logical file | optional
tags | Map[String, String] | Map containing metadata about this logical file | optional
deletionVector | [DeletionVectorDescriptor Struct](#Deletion-Vectors) | Either null (or absent in JSON) when no DV is associated with this data file, or a struct (described below) that contains necessary information about the DV that is part of this logical file. | optional
baseRowId | Long  | Default generated Row ID of the first row in the file. The default generated Row IDs of the other rows in the file can be reconstructed by adding the physical index of the row within the file to the base Row ID. See also [Row IDs](#row-ids) | optional
defaultRowCommitVersion | Long | First commit version in which an `add` action with the same `path` was committed to the table. | optional
clusteringProvider | String | The name of the clustering implementation. See also [Clustered Table](#clustered-table)| optional

The following is an example `add` action for a partitioned table:
```json
{
  "add": {
    "path": "date=2017-12-10/part-000...c000.gz.parquet",
    "partitionValues": {"date": "2017-12-10"},
    "size": 841454,
    "modificationTime": 1512909768000,
    "dataChange": true,
    "baseRowId": 4071,
    "defaultRowCommitVersion": 41,
    "stats": "{\"numRecords\":1,\"minValues\":{\"val..."
  }
}
```

The following is an example `add` action for a clustered table:
```json
{
  "add": {
    "path": "date=2017-12-10/part-000...c000.gz.parquet",
    "partitionValues": {},
    "size": 841454,
    "modificationTime": 1512909768000,
    "dataChange": true,
    "baseRowId": 4071,
    "defaultRowCommitVersion": 41,
    "clusteringProvider": "liquid",
    "stats": "{\"numRecords\":1,\"minValues\":{\"val..."
  }
}
```

The schema of the `remove` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
path| String | A relative path to a file from the root of the table or an absolute path to a file that should be removed from the table. The path is a URI as specified by [RFC 2396 URI Generic Syntax](https://www.ietf.org/rfc/rfc2396.txt), which needs to be decoded to get the data file path. | required
deletionTimestamp | Option[Long] | The time the deletion occurred, represented as milliseconds since the epoch | optional
dataChange | Boolean | When `false` the records in the removed file must be contained in one or more `add` file actions in the same version | required
extendedFileMetadata | Boolean | When `true` the fields `partitionValues` and `size` are present | optional
partitionValues| Map[String, String] | A map from partition column to value for this file. See also [Partition Value Serialization](#Partition-Value-Serialization) | optional
size| Long | The size of this data file in bytes | optional
stats | [Statistics Struct](#Per-file-Statistics) | Contains statistics (e.g., count, min/max values for columns) about the data in this logical file | optional
tags | Map[String, String] | Map containing metadata about this file | optional
deletionVector | [DeletionVectorDescriptor Struct](#Deletion-Vectors) | Either null (or absent in JSON) when no DV is associated with this data file, or a struct (described below) that contains necessary information about the DV that is part of this logical file. | optional
baseRowId | Long | Default generated Row ID of the first row in the file. The default generated Row IDs of the other rows in the file can be reconstructed by adding the physical index of the row within the file to the base Row ID. See also [Row IDs](#row-ids) | optional
defaultRowCommitVersion | Long | First commit version in which an `add` action with the same `path` was committed to the table | optional

The following is an example `remove` action.
```json
{
  "remove": {
    "path": "part-00001-9…..snappy.parquet",
    "deletionTimestamp": 1515488792485,
    "baseRowId": 4071,
    "defaultRowCommitVersion": 41,
    "dataChange": true
  }
}
```

### Add CDC File
The `cdc` action is used to add a [file](#change-data-files) containing only the data that was changed as part of the transaction. The `cdc` action is allowed to add a [Data File](#data-files) that is also added by an `add` action, when it does not contain any copied rows and the `_change_type` column is filled for all rows.

When change data readers encounter a `cdc` action in a particular Delta table version, they must read the changes made in that version exclusively using the `cdc` files. If a version has no `cdc` action, then the data in `add` and `remove` actions are read as inserted and deleted rows, respectively.

The schema of the `cdc` action is as follows:

Field Name | Data Type | Description
-|-|-
path| String | A relative path to a change data file from the root of the table or an absolute path to a change data file that should be added to the table. The path is a URI as specified by [RFC 2396 URI Generic Syntax](https://www.ietf.org/rfc/rfc2396.txt), which needs to be decoded to get the file path.
partitionValues| Map[String, String] | A map from partition column to value for this file. See also [Partition Value Serialization](#Partition-Value-Serialization)
size| Long | The size of this file in bytes
dataChange | Boolean | Should always be set to `false` for `cdc` actions because they _do not_ change the underlying data of the table
tags | Map[String, String] | Map containing metadata about this file

The following is an example of `cdc` action.

```json
{
  "cdc": {
    "path": "_change_data/cdc-00001-c…..snappy.parquet",
    "partitionValues": {},
    "size": 1213,
    "dataChange": false
  }
}
```

#### Writer Requirements for AddCDCFile

For [Writer Versions 4 up to 6](#Writer-Version-Requirements), all writers must respect the `delta.enableChangeDataFeed` configuration flag in the metadata of the table. When `delta.enableChangeDataFeed` is `true`, writers must produce the relevant `AddCDCFile`'s for any operation that changes data, as specified in [Change Data Files](#change-data-files).

For Writer Version 7, all writers must respect the `delta.enableChangeDataFeed` configuration flag in the metadata of the table only if the feature `changeDataFeed` exists in the table `protocol`'s `writerFeatures`.

#### Reader Requirements for AddCDCFile

When available, change data readers should use the `cdc` actions in a given table version instead of computing changes from the underlying data files referenced by the `add` and `remove` actions.
Specifically, to read the row-level changes made in a version, the following strategy should be used:
1. If there are `cdc` actions in this version, then read only those to get the row-level changes, and skip the remaining `add` and `remove` actions in this version.
2. Otherwise, if there are no `cdc` actions in this version, read and treat all the rows in the `add` and `remove` actions as inserted and deleted rows, respectively.
3. Change data readers should return the following extra columns:

    Field Name | Data Type | Description
    -|-|-
    _commit_version|`Long`| The table version containing the change. This can be derived from the name of the Delta log file that contains actions.
    _commit_timestamp|`Timestamp`| The timestamp associated when the commit was created. Depending on whether [In-Commit Timestamps](#in-commit-timestamps) are enabled, this is derived from either the `inCommitTimestamp` field of the `commitInfo` action of the version's Delta log file, or from the Delta log file's modification time.

##### Note for non-change data readers

In a table with Change Data Feed enabled, the data Parquet files referenced by `add` and `remove` actions are allowed to contain an extra column `_change_type`. This column is not present in the table's schema. When accessing these files, readers should disregard this column and only process columns defined within the table's schema.

### Transaction Identifiers
Incremental processing systems (e.g., streaming systems) that track progress using their own application-specific versions need to record what progress has been made, in order to avoid duplicating data in the face of failures and retries during a write.
Transaction identifiers allow this information to be recorded atomically in the transaction log of a delta table along with the other actions that modify the contents of the table.

Transaction identifiers are stored in the form of `appId` `version` pairs, where `appId` is a unique identifier for the process that is modifying the table and `version` is an indication of how much progress has been made by that application.
The atomic recording of this information along with modifications to the table enables these external system to make their writes into a Delta table _idempotent_.

For example, the [Delta Sink for Apache Spark's Structured Streaming](https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/sources/DeltaSink.scala) ensures exactly-once semantics when writing a stream into a table using the following process:
 1. Record in a write-ahead-log the data that will be written, along with a monotonically increasing identifier for this batch.
 2. Check the current version of the transaction with `appId = streamId` in the target table. If this value is greater than or equal to the batch being written, then this data has already been added to the table and processing can skip to the next batch.
 3. Write the data optimistically into the table.
 4. Attempt to commit the transaction containing both the addition of the data written out and an updated `appId` `version` pair.

The semantics of the application-specific `version` are left up to the external system.
Delta only ensures that the latest `version` for a given `appId` is available in the table snapshot.
The Delta transaction protocol does not, for example, assume monotonicity of the `version` and it would be valid for the `version` to decrease, possibly representing a "rollback" of an earlier transaction.

The schema of the `txn` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
appId | String | A unique identifier for the application performing the transaction | required
version | Long | An application-specific numeric identifier for this transaction | required
lastUpdated | Option[Long] | The time when this transaction action is created, in milliseconds since the Unix epoch | optional

The following is an example `txn` action:
```json
{
  "txn": {
    "appId":"3ba13872-2d47-4e17-86a0-21afd2a22395",
    "version":364475
  }
}
```

### Protocol Evolution
The `protocol` action is used to increase the version of the Delta protocol that is required to read or write a given table.
Protocol versioning allows a newer client to exclude older readers and/or writers that are missing features required to correctly interpret the transaction log.
The _protocol version_ will be increased whenever non-forward-compatible changes are made to this specification.
In the case where a client is running an invalid protocol version, an error should be thrown instructing the user to upgrade to a newer protocol version of their Delta client library.

Since breaking changes must be accompanied by an increase in the protocol version recorded in a table or by the addition of a table feature, clients can assume that unrecognized actions, fields, and/or metadata domains are never required in order to correctly interpret the transaction log. Clients must ignore such unrecognized fields, and should not produce an error when reading a table that contains unrecognized fields.

Reader Version 3 and Writer Version 7 add two lists of table features to the protocol action. The capability for readers and writers to operate on such a table is not only dependent on their supported protocol versions, but also on whether they support all features listed in `readerFeatures` and `writerFeatures`. See [Table Features](#table-features) section for more information.

The schema of the `protocol` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
minReaderVersion | Int | The minimum version of the Delta read protocol that a client must implement in order to correctly *read* this table | required
minWriterVersion | Int | The minimum version of the Delta write protocol that a client must implement in order to correctly *write* this table | required
readerFeatures | Array[String] | A collection of features that a client must implement in order to correctly read this table (exist only when `minReaderVersion` is set to `3`) | optional
writerFeatures | Array[String] | A collection of features that a client must implement in order to correctly write this table (exist only when `minWriterVersion` is set to `7`) | optional

Some example Delta protocols:
```json
{
  "protocol":{
    "minReaderVersion":1,
    "minWriterVersion":2
  }
}
```

A table that is using table features only for writers:
```json
{
  "protocol":{
    "readerVersion":2,
    "writerVersion":7,
    "writerFeatures":["columnMapping","identityColumns"]
  }
}
```
Reader version 2 in the above example does not support listing reader features but supports Column Mapping. This example is equivalent to the next one, where Column Mapping is represented as a reader table feature.

A table that is using table features for both readers and writers:
```json
{
  "protocol": {
    "readerVersion":3,
    "writerVersion":7,
    "readerFeatures":["columnMapping"],
    "writerFeatures":["columnMapping","identityColumns"]
  }
}
```

### Commit Provenance Information
A delta file can optionally contain additional provenance information about what higher-level operation was being performed as well as who executed it.

When the `catalogManaged` table feature is enabled, the `commitInfo` action must have a field
`txnId` that stores a unique transaction identifier string.

Implementations are free to store any valid JSON-formatted data via the `commitInfo` action.

When [In-Commit Timestamps](#in-commit-timestamps) are enabled, writers are required to include a `commitInfo` action with every commit, which must include the `inCommitTimestamp` field. Also, the `commitInfo` action must be first action in the commit.

An example of storing provenance information related to an `INSERT` operation:
```json
{
  "commitInfo":{
    "timestamp":1515491537026,
    "userId":"100121",
    "userName":"michael@databricks.com",
    "operation":"INSERT",
    "operationParameters":{"mode":"Append","partitionBy":"[]"},
    "notebook":{
      "notebookId":"4443029",
      "notebookPath":"Users/michael@databricks.com/actions"},
      "clusterId":"1027-202406-pooh991"
  }  
}
```

### Domain Metadata
The domain metadata action contains a configuration (string) for a named metadata domain. Two overlapping transactions conflict if they both contain a domain metadata action for the same metadata domain.

There are two types of metadata domains:
1. **User-controlled metadata domains** have names that start with anything other than the `delta.` prefix. Any Delta client implementation or user application can modify these metadata domains, and can allow users to modify them arbitrarily. Delta clients and user applications are encouraged to use a naming convention designed to avoid conflicts with other clients' or users' metadata domains (e.g. `com.databricks.*` or `org.apache.*`).
2. **System-controlled metadata domains** have names that start with the `delta.` prefix. This prefix is reserved for metadata domains defined by the Delta spec, and Delta client implementations must not allow users to modify the metadata for system-controlled domains. A Delta client implementation should only update metadata for system-controlled domains that it knows about and understands. System-controlled metadata domains are used by various table features and each table feature may impose additional semantics on the metadata domains it uses.

The schema of the `domainMetadata` action is as follows:

Field Name | Data Type | Description
-|-|-
domain | String | Identifier for this domain (system- or user-provided)
configuration | String | String containing configuration for the metadata domain
removed | Boolean | When `true`, the action serves as a tombstone to logically delete a metadata domain. Writers should preserve an accurate pre-image of the configuration.

To support this feature:
- The table must be on Writer Version 7.
- A feature name `domainMetadata` must exist in the table's `writerFeatures`.

#### Reader Requirements for Domain Metadata
- Readers are not required to support domain metadata.
- Readers who choose not to support domain metadata should ignore metadata domain actions as unrecognized (see [Protocol Evolution](#protocol-evolution)) and snapshots should not include any metadata domains.
- Readers who choose to support domain metadata must apply [Action Reconciliation](#action-reconciliation) to all metadata domains and snapshots must include them -- even if the reader does not understand them.
- Any system-controlled domain that imposes any requirements on readers is a [breaking change](#protocol-evolution), and must be part of a reader-writer table feature that specifies the desired behavior.

#### Writer Requirements for Domain Metadata
- Writers must preserve all domains even if they don't understand them.
- Writers must not allow users to modify or delete system-controlled domains.
- Writers must only modify or delete system-controlled domains they understand.
- Any system-controlled domain that imposes additional requirements on the writer is a [breaking change](#protocol-evolution), and must be part of a writer table feature that specifies the desired behavior.

The following is an example `domainMetadata` action:
```json
{
  "domainMetadata": {
    "domain": "delta.deltaTableFeatureX",
    "configuration": "{\"key1\":\"value1\"}",
    "removed": false
  }
}
```

### Sidecar File Information
The `sidecar` action references a [sidecar file](#sidecar-files) which provides some of the checkpoint's file actions.
This action is only allowed in checkpoints following [V2 spec](#v2-spec).
The schema of `sidecar` action is as follows:

Field Name | Data Type | Description | optional/required
-|-|-|-
path | String | URI-encoded path to the sidecar file. Because sidecar files must always reside in the table's own _delta_log/_sidecars directory, implementations are encouraged to store only the file's name (without scheme or parent directories). | required
sizeInBytes | Long | Size of the sidecar file. | required
modificationTime | Long | The time this logical file was created, as milliseconds since the epoch. | required
tags|`Map[String, String]`|Map containing any additional metadata about the checkpoint sidecar file. | optional

The following is an example `sidecar` action:
```json
{
  "sidecar":{
    "path": "016ae953-37a9-438e-8683-9a9a4a79a395.parquet",
    "sizeInBytes": 2304522,
    "modificationTime": 1512909768000,
    "tags": {}
  }
}
```

#### Checkpoint Metadata
This action is only allowed in checkpoints following [V2 spec](#v2-spec).
It describes the details about the checkpoint. It has the following schema:

Field Name | Data Type | Description | optional/required
-|-|-|-
version|`Long`|The checkpoint version.| required
tags|`Map[String, String]`|Map containing any additional metadata about the v2 spec checkpoint.| optional

##### Checkpoint Metadata Tags

The following tag keys may be present in the `tags` map. All are optional, so there is no requirement for writers to produce these and readers cannot assume their presence.

Tag Key | Value Type | Description
-|-|-
sidecarNumActions|`String` (parseable as `Long`)|The total number of actions stored across all [sidecar files](#sidecar-files) in this checkpoint.
sidecarSizeInBytes|`String` (parseable as `Long`)|The total size in bytes across all [sidecar files](#sidecar-files) in this checkpoint.
numOfAddFiles|`String` (parseable as `Long`)|The number of `add` file actions in this checkpoint.
sidecarFileSchema|`String` (JSON-encoded `StructType`)|The schema of the [sidecar files](#sidecar-files) in this checkpoint. The value is the JSON serialization of the sidecar file's Parquet schema. Readers can use this to avoid reading the Parquet footer of sidecar files to determine their schema.

E.g.
```json
{
  "checkpointMetadata":{
    "version":1,
    "tags":{
      "sidecarNumActions":"1234",
      "sidecarSizeInBytes":"5678",
      "numOfAddFiles":"42",
      "sidecarFileSchema":"{\"type\":\"struct\",\"fields\":[{\"name\":\"add\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"path\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]},\"nullable\":true,\"metadata\":{}},{\"name\":\"remove\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"path\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]},\"nullable\":true,\"metadata\":{}}]}"
    }
  }
}
```

# Action Reconciliation
A given snapshot of the table can be computed by replaying the events committed to the table in ascending order by commit version. A given snapshot of a Delta table consists of:

 - A single `protocol` action
 - A single `metaData` action
 - A collection of `txn` actions with unique `appId`s
 - A collection of `domainMetadata` actions with unique `domain`s, excluding tombstones (i.e. actions with `removed=true`).
 - A collection of `add` actions with unique path keys, corresponding to the newest (path, deletionVector.uniqueId) pair encountered for each path.
 - A collection of `remove` actions with unique `(path, deletionVector.uniqueId)` keys. The intersection of the primary keys in the `add` collection and `remove` collection must be empty. That means a logical file cannot exist in both the `remove` and `add` collections at the same time; however, the same *data file* can exist with *different* DVs in the `remove` collection, as logically they represent different content. The `remove` actions act as _tombstones_, and only exist for the benefit of the VACUUM command. Snapshot reads only return `add` actions on the read path.
 
To achieve the requirements above, related actions from different delta files need to be reconciled with each other:
 
 - The latest `protocol` action seen wins
 - The latest `metaData` action seen wins
 - For `txn` actions, the latest `version` seen for a given `appId` wins
 - For `domainMetadata`, the latest `domainMetadata` seen for a given `domain` wins. The actions with `removed=true` act as tombstones to suppress earlier versions. Snapshot reads do _not_ return removed `domainMetadata` actions.
 - For `commitInfo` actions, only the `commitInfo` from the commit at the snapshot version is included in the snapshot. [Checkpoints](#checkpoints) and [log compaction files](#log-compaction-files) do not preserve `commitInfo` actions, so this information must be read from the JSON commit file at the snapshot version.
 - Logical files in a table are identified by their `(path, deletionVector.uniqueId)` primary key. File actions (`add` or `remove`) reference logical files, and a log can contain any number of references to a single file.
 - To replay the log, scan all file actions and keep only the newest reference for each logical file.
 - `add` actions in the result identify logical files currently present in the table (for queries). `remove` actions in the result identify tombstones of logical files no longer present in the table (for VACUUM).
 - [v2 checkpoint spec](#v2-spec) actions are not allowed in normal commit files, and do not participate in log replay.

# Table Features
Table features must only exist on tables that have a supported protocol version. When the table's Reader Version is 3, `readerFeatures` must exist in the `protocol` action, and when the Writer Version is 7, `writerFeatures` must exist in the `protocol` action. `readerFeatures` and `writerFeatures` define the features that readers and writers must implement in order to read and write this table.

Readers and writers must not ignore table features when they are present:
 - to read a table, readers must implement and respect all features listed in `readerFeatures`;
 - to write a table, writers must implement and respect all features listed in `writerFeatures`. Because writers have to read the table (or only the Delta log) before write, they must implement and respect all reader features as well.

## Table Features for New and Existing Tables
It is possible to create a new table or upgrade an existing table to the protocol versions that supports the use of table features. A table must support either the use of writer features or both reader and writer features. It is illegal to support reader but not writer features.

For new tables, when a new table is created with a Reader Version up to 2 and Writer Version 7, its `protocol` action must only contain `writerFeatures`. When a new table is created with Reader Version 3 and Writer Version 7, its `protocol` action must contain both `readerFeatures` and `writerFeatures`. Creating a table with a Reader Version 3 and Writer Version less than 7 is not allowed.

When upgrading an existing table to Reader Version 3 and/or Writer Version 7, the client should, on a best effort basis, determine which features supported by the original protocol version are used in any historical version of the table, and add only used features to reader and/or writer feature sets. The client must assume a feature has been used, unless it can prove that the feature is *definitely* not used in any historical version of the table that is reachable by time travel. 

For example, given a table on Reader Version 1 and Writer Version 4, along with four versions:
 1. Table property change: set `delta.enableChangeDataFeed` to `true`.
 2. Data change: three rows updated.
 3. Table property change: unset `delta.enableChangeDataFeed`.
 4. Table protocol change: upgrade protocol to Reader Version 3 and Writer Version 7.

To produce Version 4, a writer could look at only Version 3 and discover that Change Data Feed has not been used. But in fact, this feature has been used and the table does contain some Change Data Files for Version 2. This means that, to determine all features that have ever been used by the table, a writer must either scan the whole history (which is very time-consuming) or assume the worst case: all features supported by protocol `(1, 4)` has been used.

## Supported Features
A feature is supported by a table when its name is in the `protocol` action’s `readerFeatures` and/or `writerFeatures`. Subsequent read and/or write operations on this table must respect the feature. Clients must not remove the feature from the `protocol` action.

Writers are allowed to add support of a feature to the table by adding its name to `readerFeatures` or `writerFeatures`. Reader features should be listed in both `readerFeatures` and `writerFeatures` simultaneously, while writer features should be listed only in `writerFeatures`. It is not allowed to list a feature only in `readerFeatures` but not in `writerFeatures`.

A feature being supported does not imply that it is active. For example, a table may have the [Append-only Tables](#append-only-tables) feature (feature name `appendOnly`) listed in `writerFeatures`, but it does not have a table property `delta.appendOnly` that is set to `true`. In such a case the table is not append-only, and writers are allowed to change, remove, and rearrange data. However, writers must know that the table property `delta.appendOnly` should be checked before writing the table.

## Active Features
A feature is active on a table when it is supported *and* its metadata requirements are satisfied. Each feature defines its own metadata requirements, as stated in the corresponding sections of this document. For example, the Append-only feature is active when the `appendOnly` feature name is present in a `protocol`'s `writerFeatures` *and* a table property `delta.appendOnly` set to `true`.

# Column Mapping
Delta can use column mapping to avoid any column naming restrictions, and to support the renaming and dropping of columns without having to rewrite all the data. There are two modes of column mapping, by `name` and by `id`. In both modes, every column - nested or leaf - is assigned a _physical_ name, and a unique 32-bit integer as an id. The physical name is stored as part of the column metadata with the key `delta.columnMapping.physicalName`. The column id is stored within the metadata with the key `delta.columnMapping.id`.

## Field Path
A _field path_ is the path from the schema root to a [struct field](#struct-field), formed by the ordered sequence of field names along that path. When the path traverses an [Array Type](#array-type) element, or a [Map Type](#map-type) key or value, the path component is `element`, `key`, or `value`, respectively. A _physical field path_ exists only when Column Mapping mode is `id` or `name`; it is formed by replacing each struct field name in a field path with that struct field's physical name. In these modes, a physical field path must be unique across all versions of the table. This supports cheap column deletions in `name` mode.

The column mapping is governed by the table property `delta.columnMapping.mode` being one of `none`, `id`, and `name`. The table property should only be honored if the table's protocol has reader and writer versions and/or table features that support the `columnMapping` table feature. For readers this is Reader Version 2, or Reader Version 3 with the `columnMapping` table feature listed as supported. For writers this is Writer Version 5 or 6, or Writer Version 7 with the `columnMapping` table feature supported.

The following is an example for the column definition of a table that leverages column mapping. See the [appendix](#schema-serialization-format) for a more complete schema definition.
```json
{
    "name" : "e",
    "type" : {
      "type" : "array",
      "elementType" : {
        "type" : "struct",
        "fields" : [ {
          "name" : "d",
          "type" : "integer",
          "nullable" : false,
          "metadata" : { 
            "delta.columnMapping.id": 5,
            "delta.columnMapping.physicalName": "col-a7f4159c-53be-4cb0-b81a-f7e5240cfc49"
          }
        } ]
      },
      "containsNull" : true
    },
    "nullable" : true,
    "metadata" : { 
      "delta.columnMapping.id": 4,
      "delta.columnMapping.physicalName": "col-5f422f40-de70-45b2-88ab-1d5c90e94db1"
    }
  }
```
In this example, the field path of the nested field `d` is `["e", "element", "d"]`, and its physical field path is `["col-5f422f40-de70-45b2-88ab-1d5c90e94db1", "element", "col-a7f4159c-53be-4cb0-b81a-f7e5240cfc49"]`.

## Writer Requirements for Column Mapping
In order to support column mapping, writers must:
 - Write `protocol` and `metaData` actions when Column Mapping is turned on for the first time:
   - If the table is on Writer Version 5 or 6: write a `metaData` action to add the `delta.columnMapping.mode` table property;
   - If the table is on Writer Version 7:
     - write a `protocol` action to add the feature `columnMapping` to both `readerFeatures` and `writerFeatures`, and
     - write a `metaData` action to add the `delta.columnMapping.mode` table property.
 - Write data files by using the _physical name_ that is chosen for each column. The physical name of the column is static and can be different than the _display name_ of the column, which is changeable.
 - Write the 32 bit integer column identifier as part of the `field_id` field of the `SchemaElement` struct in the [Parquet Thrift specification](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift).
 - Track partition values, column level statistics, and [clustering column](#clustered-table) names with the physical name of the column in the transaction log.
 - Assign a physical name for each new column that is added to the schema, and ensure the physical field path of the new column is unique across all versions of the table. In addition, column identifiers need to be assigned to each column. The maximum id that is assigned to a column is tracked as the table property `delta.columnMapping.maxColumnId`. This is an internal table property that cannot be configured by users. This value must increase monotonically as new columns are introduced and committed to the table alongside the introduction of the new columns to the schema.

## Reader Requirements for Column Mapping
If the table is on Reader Version 2, or if the table is on Reader Version 3 and the feature `columnMapping` is present in `readerFeatures`, readers and writers must read the table property `delta.columnMapping.mode` and do one of the following.

In `none` mode, or if the table property is not present, readers must read the parquet files by using the display names (the `name` field of the column definition) of the columns in the schema.

In `id ` mode, readers must resolve columns by using the `field_id` in the parquet metadata for each file, as given by the column metadata property `delta.columnMapping.id` in the Delta schema. Partition values and column level statistics must be resolved by their *physical names* for each `add` entry in the transaction log. If a data file does not contain field ids, readers must refuse to read that file or return nulls for each column. For ids that cannot be found in a file, readers must return `null` values for those columns.

In `name` mode, readers must resolve columns in the data files by their physical names as given by the column metadata property `delta.columnMapping.physicalName` in the Delta schema. Partition values and column level statistics will also be resolved by their physical names. For columns that are not found in the files, `null`s need to be returned. Column ids are not used in this mode for resolution purposes.

# Deletion Vectors
To support this feature:
 - To support Deletion Vectors, a table must have Reader Version 3 and Writer Version 7. A feature name `deletionVectors` must exist in the table's `readerFeatures` and `writerFeatures`.

When supported:
 - A table may have a metadata property `delta.enableDeletionVectors` in the Delta schema set to `true`. Writers must only write new Deletion Vectors (DVs) when this property is set to `true`.
 - A table's `add` and `remove` actions can optionally include a DV that provides information about logically deleted rows, that are however still physically present in the underlying data file and must thus be skipped during processing. Readers must read the table considering the existence of DVs, even when the `delta.enableDeletionVectors` table property is not set.

DVs can be stored and accessed in different ways, indicated by the `storageType` field. The Delta protocol currently supports inline or on-disk storage, where the latter can be accessed either by a relative path derived from a UUID or an absolute path.

## Deletion Vector Descriptor Schema

The schema of the `DeletionVectorDescriptor` struct is as follows:

Field Name | Data Type | Description
-|-|-
storageType | String | A single character to indicate how to access the DV. Legal options are: `['u', 'i', 'p']`.
pathOrInlineDv | String | Three format options are currently proposed:<ul><li>If `storageType = 'u'` then  `<random prefix - optional><base85 encoded uuid>`: The deletion vector is stored in a file with a path relative to the data directory of this Delta table, and the  file name can be reconstructed from the UUID. See Derived Fields for how to reconstruct the file name. The random prefix is recovered as the extra characters before the (20 characters fixed length) uuid.</li><li>If `storageType = 'i'` then `<base85 encoded bytes>`: The deletion vector is stored inline in the log. The format used is the `RoaringBitmapArray` format also used when the DV is stored on disk and described in [Deletion Vector Format](#Deletion-Vector-Format).</li><li>If `storageType = 'p'` then `<absolute path>`: The DV is stored in a file with an absolute path given by this path, which has the same format as the `path` field in the `add`/`remove` actions.</li></ul>
offset | Option[Int] | Start of the data for this DV in number of bytes from the beginning of the file it is stored in. Always `None` (absent in JSON) when `storageType = 'i'`. Interpret as `0` if absent for other `storageType`s.
sizeInBytes | Int | Size of the serialized DV in bytes (raw data size, i.e. before base85 encoding, if inline).
cardinality | Long | Number of rows the given DV logically removes from the file.

The concrete Base85 variant used is [Z85](https://rfc.zeromq.org/spec/32/), because it is JSON-friendly.

### Derived Fields

Some fields that are necessary to use the DV are not stored explicitly but can be derived in code from the stored fields.

Field Name | Data Type | Description | Computed As
-|-|-|-
uniqueId | String | Uniquely identifies a DV for a given file. This is used for snapshot reconstruction to differentiate the same file with different DVs in successive versions. | If `offset` is `None` then `<storageType><pathOrInlineDv>`. <br> Otherwise `<storageType><pathOrInlineDv>@<offset>`.
absolutePath | String/URI/Path | The absolute path of the DV file. Can be calculated for relative path DVs by providing a parent directory path. | If `storageType='p'`, just use the already absolute path. If `storageType='u'`, the DV is stored at `<parent path>/<random prefix>/deletion_vector_<uuid in canonical textual representation>.bin`. This is not a legal field if `storageType='i'`, as an inline DV has no absolute path.

### JSON Example 1 — On Disk with Relative Path (with Random Prefix)
```json
{
  "storageType" : "u",
  "pathOrInlineDv" : "ab^-aqEH.-t@S}K{vb[*k^",
  "offset" : 4,
  "sizeInBytes" : 40,
  "cardinality" : 6
}
```
Assuming that this DV is stored relative to an `s3://mytable/` directory, the absolute path to be resolved here would be: `s3://mytable/ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin`.

### JSON Example 2 — On Disk with Absolute Path
```json
{
  "storageType" : "p",
  "pathOrInlineDv" : "s3://mytable/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin",
  "offset" : 4,
  "sizeInBytes" : 40,
  "cardinality" : 6
}
```

### JSON Example 3 — Inline
```json
{
  "storageType" : "i",
  "pathOrInlineDv" : "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
  "sizeInBytes" : 40,
  "cardinality" : 6
}
```
The row indexes encoded in this DV are: 3, 4, 7, 11, 18, 29.

## Reader Requirements for Deletion Vectors
If a snapshot contains logical files with records that are invalidated by a DV, then these records *must not* be returned in the output.

## Writer Requirement for Deletion Vectors
When adding a logical file with a deletion vector, then that logical file must have correct `numRecords` information for the data file in the `stats` field.

# Catalog-managed tables

With this feature enabled, the [catalog](#terminology-catalogs) that manages the table becomes the
source of truth for whether a given commit attempt succeeded.

The table feature defines the parts of the [commit protocol](#commit-protocol) that directly impact
the Delta table (e.g. atomicity requirements, publishing, etc). The Delta client and catalog
together are responsible for implementing the Delta-specific aspects of commit as defined by this
spec, but are otherwise free to define their own APIs and protocols for communication with each
other.

**NOTE**: Filesystem-based access to catalog-managed tables is not supported. Delta clients are
expected to discover and access catalog-managed tables through the managing catalog, not by direct
listing in the filesystem. This feature is primarily designed to warn filesystem-based readers that
might attempt to access a catalog-managed table's storage location without going through the catalog
first, and to block filesystem-based writers who could otherwise corrupt both the table and the
catalog by failing to commit through the catalog.

Before we can go into details of this protocol feature, we must first align our terminology.

## Terminology: Commits

A commit is a set of [actions](#actions) that transform a Delta table from version `v - 1` to `v`.
It contains the same kind of content as is stored in a [Delta file](#delta-log-entries).

A commit may be stored in the file system as a Delta file - either _published_ or _staged_ - or
stored _inline_ in the managing catalog, using whatever format the catalog prefers.

There are several types of commits:

1. **Proposed commit**:  A commit that a Delta client has proposed for the next version of the
   table. It could be _staged_ or _inline_. It will either become _ratified_ or be rejected.

2. <a name="staged-commit">**Staged commit**</a>: A commit that is written to disk at
   `_delta_log/_staged_commits/<v>.<uuid>.json`. It has the same content and format as a published
   Delta file.
    - Here, the `uuid` is a random UUID that is generated for each commit and `v` is the version
      which is proposed to be committed, zero-padded to 20 digits.
    - The mere existence of a staged commit does not mean that the file has been ratified or even
      proposed. It might correspond to a failed or in-progress commit attempt.
    - The catalog is the source of truth around which staged commits are ratified.
    - The catalog stores only the location, not the content, of a staged (and ratified) commit.

3. <a name="inline-commit">**Inline commit**</a>: A proposed commit that is not written to disk but
   rather has its content sent to the catalog for the catalog to store directly.

4. <a name="ratified-commit">**Ratified commit**</a>: A proposed commit that a catalog has
   determined has won the commit at the desired version of the table.
    - The catalog must store ratified commits (that is, the staged commit's location or the inline
      commit's content) until they are published to the `_delta_log` directory.
    - A ratified commit may or may not yet be published.
    - A ratified commit may or may not even be stored by the catalog at all - the catalog may
      have just atomically published it to the filesystem directly, relying on PUT-if-absent
      primitives to facilitate the ratification and publication all in one step.

5. <a name="published-commit">**Published commit**</a>: A ratified commit that has been copied into
   the `_delta_log` as a normal Delta file, i.e. `_delta_log/<v>.json`.
    - Here, the `v` is the version which is being committed, zero-padded to 20 digits.
    - The existence of a `<v>.json` file proves that the corresponding version `v` is ratified,
      regardless of whether the table is catalog-managed or filesystem-based. The catalog is allowed
      to return information about published commits, but Delta clients can also use filesystem
      listing operations to directly discover them.
    - Published commits do not need to be stored by the catalog.

## Terminology: Delta Client

This is the component that implements support for reading and writing Delta tables, and implements
the logic required by the `catalogManaged` table feature. Among other things, it
- triggers the filesystem listing, if needed, to discover published commits
- generates the commit content (the set of [actions](#actions))
- works together with the query engine to trigger the commit process and invoke the client-side
  catalog component with the commit content

The Delta client is also responsible for defining the client-side API that catalogs should target.
That is, there must be _some_ API that the [catalog client](#catalog-client) can use to communicate
to the Delta client the subset of catalog-managed information that the Delta client cares about.
This protocol feature is concerned with what information Delta cares about, but leaves to Delta
clients the design of the API they use to obtain that information from catalog clients.

## Terminology: Catalogs

1. **Catalog**: A catalog is an entity which manages a Delta table, including its creation, writes,
   reads, and eventual deletion.
    - It could be backed by a database, a filesystem, or any other persistence mechanism.
    - Each catalog has its own spec around how catalog clients should interact with them, and how
      they perform a commit.

2. <a name="catalog-client">**Catalog Client**</a>: The catalog always has a client-side component
   which the Delta client interacts with directly. This client-side component has two primary
   responsibilities:
    - implement any client-side catalog-specific logic (such as staging or
      [publishing](#publishing-commits) commits)
    - communicate with the Catalog Server, if any

3. **Catalog Server**: The catalog may also involve a server-side component which the client-side
   component would be responsible to communicate with.
    - This server is responsible for coordinating commits and potentially persisting table metadata
      and enforcing authorization policies.
    - Not all catalogs require a server; some may be entirely client-side, e.g. filesystem-backed
      catalogs, or they may make use of a generic database server and implement all of the catalog's
      business logic client-side.

**NOTE**: This specification outlines the responsibilities and actions that catalogs must implement.
This spec does its best not to assume any specific catalog _implementation_, though it does call out
likely client-side and server-side responsibilities. Nonetheless, what a given catalog does
client-side or server-side is up to each catalog implementation to decide for itself.

## Catalog Responsibilities

When the `catalogManaged` table feature is enabled, a catalog performs commits to the table on behalf
of the Delta client.

As stated above, the Delta spec does not mandate any particular client-server design or API for
catalogs that manage Delta tables. However, the catalog does need to provide certain capabilities
for reading and writing Delta tables:

- Atomically commit a version `v` with a given set of `actions`. This is explained in detail in the
  [commit protocol](#commit-protocol) section.
- Retrieve information about recent ratified commits and the latest ratified version on the table.
  This is explained in detail in the [Getting Ratified Commits from the Catalog](#getting-ratified-commits-from-the-catalog) section.
- Though not required, it is encouraged that catalogs also return the latest table-level metadata,
  such as the latest Protocol and Metadata actions, for the table. This can provide significant
  performance advantages to conforming Delta clients, who may forgo log replay and instead trust
  the information provided by the catalog during query planning.

## Reading Catalog-managed Tables

A catalog-managed table can have a mix of (a) published and (b) ratified but non-published commits.
The catalog is the source of truth for ratified commits. Also recall that ratified commits can be
[staged commits](#staged-commit) that are persisted to the `_delta_log/_staged_commits` directory,
or [inline commits](#inline-commit) whose content the catalog stores directly.

For example, suppose the `_delta_log` directory contains the following files:

```
00000000000000000000.json
00000000000000000001.json
00000000000000000002.checkpoint.parquet
00000000000000000002.json
00000000000000000003.00000000000000000005.compacted.json
00000000000000000003.json
00000000000000000004.json
00000000000000000005.json
00000000000000000006.json
00000000000000000007.json
_staged_commits/00000000000000000007.016ae953-37a9-438e-8683-9a9a4a79a395.json // ratified and published
_staged_commits/00000000000000000008.7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.json // ratified
_staged_commits/00000000000000000008.b91807ba-fe18-488c-a15e-c4807dbd2174.json // rejected
_staged_commits/00000000000000000010.0f707846-cd18-4e01-b40e-84ee0ae987b0.json // not yet ratified
_staged_commits/00000000000000000010.7a980438-cb67-4b89-82d2-86f73239b6d6.json // partial file
```

Further, suppose the catalog stores the following ratified commits:
```
{
  7  -> "00000000000000000007.016ae953-37a9-438e-8683-9a9a4a79a395.json",
  8  -> "00000000000000000008.7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.json",
  9  -> <inline commit: content stored by the catalog directly>
}
```

Some things to note are:
- the catalog isn't aware that commit 7 was already published - perhaps the response from the
  filesystem was dropped
- commit 9 is an inline commit
- neither of the two staged commits for version 10 have been ratified

To read such tables, Delta clients must first contact the catalog to get the ratified commits. This
informs the Delta client of commits [7, 9] as well as the latest ratified version, 9.

If this information is insufficient to construct a complete snapshot of the table, Delta clients
must LIST the `_delta_log` directory to get information about the published commits. For commits
that are both returned by the catalog and already published, Delta clients must treat the catalog's
version as authoritative and read the commit returned by the catalog. Additionally, Delta clients
must ignore any files with versions greater than the latest ratified commit version returned by the
catalog.

Combining these two sets of files and commits enables Delta clients to generate a snapshot at the
latest version of the table.

**NOTE**: This spec prescribes the _minimum_ required interactions between Delta clients and
catalogs for commits. Catalogs may very well expose APIs and work with Delta clients to be
informed of other non-commit [file types](#file-types), such as checkpoint, log
compaction, and version checksum files. This would allow catalogs to return additional
information to Delta clients during query and scan planning, potentially allowing Delta
clients to avoid LISTing the filesystem altogether.

## Commit Protocol

To start, Delta Clients send the desired actions to be committed to the client-side component of the
catalog.

This component then has several options for proposing, ratifying, and publishing the commit,
detailed below.

- Option 1: Write the actions (likely client-side) to a [staged commit file](#staged-commit) in the
  `_delta_log/_staged_commits` directory and then ratify the staged commit (likely server-side) by
  atomically recording (in persistent storage of some kind) that the file corresponds to version `v`.
- Option 2: Treat this as an [inline commit](#inline-commit) (i.e. likely that the client-side
  component sends the contents to the server-side component) and atomically record (in persistent
  storage of some kind) the content of the commit as version `v` of the table.
- Option 3: Catalog implementations that use PUT-if-absent (client- or server-side) can ratify and
  publish all-in-one by atomically writing a [published commit file](#published-commit)
  in the `_delta_log` directory. Note that this commit will be considered to have succeeded as soon
  as the file becomes visible in the filesystem, regardless of when or whether the catalog is made
  aware of the successful publish. The catalog does not need to store these files.

A catalog must not ratify version `v` until it has ratified version `v - 1`, and it must ratify
version `v` at most once.

The catalog must store both flavors of ratified commits (staged or inline) and make them available
to readers until they are [published](#publishing-commits).

For performance reasons, Delta clients are encouraged to establish an API contract where the catalog
provides the latest ratified commit information whenever a commit fails due to version conflict.

## Getting Ratified Commits from the Catalog

Even after a commit is ratified, it is not discoverable through filesystem operations until it is
[published](#publishing-commits).

The catalog-client is responsible to implement an API (defined by the Delta client) that Delta clients can
use to retrieve the latest ratified commit version (authoritative), as well as the set of ratified
commits the catalog is still storing for the table. If some commits needed to complete the snapshot
are not stored by the catalog, as they are already published, Delta clients can issue a filesystem
LIST operation to retrieve them.

Delta clients must establish an API contract where the catalog provides ratified commit information
as part of the standard table resolution process performed at query planning time.

## Publishing Commits

Publishing is the process of copying the ratified commit with version `<v>` to
`_delta_log/<v>.json`. The ratified commit may be a staged commit located in
`_delta_log/_staged_commits/<v>.<uuid>.json`, or it may be an inline commit whose content the
catalog stores itself. Because the content of a ratified commit is immutable, it does not matter
whether the client-side, server-side, or both catalog components initiate publishing.

Implementations are strongly encouraged to publish commits promptly. This reduces the number of
commits the catalog needs to store internally (and serve up to readers).

Commits must be published _in order_. That is, version `v - 1` must be published _before_ version
`v`.

**NOTE**: Because commit publishing can happen at any time after the commit succeeds, the file
modification timestamp of the published file will not accurately reflect the original commit time.
For this reason, catalog-managed tables must use [in-commit-timestamps](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#in-commit-timestamps)
to ensure stability of time travel reads. Refer to [Writer Requirements for Catalog-managed Tables](#writer-requirements-for-catalog-managed-tables)
section for more details.

## Maintenance Operations on Catalog-managed Tables

[Checkpoints](#checkpoints-1) and [Log Compaction Files](#log-compaction-files) can only be created
for versions that are already published in the `_delta_log`. In other words, in order to checkpoint
version `v` or produce a log compaction file for commit range `x <= v <= y`, `_delta_log/<v>.json`
must exist.

Notably, the [Version Checksum File](#version-checksum-file) for version `v` _can_ be created in the
`_delta_log` even if the commit for version `v` is not published.

By default, maintenance operations are prohibited unless the managing catalog explicitly permits
the client to run them. The only exceptions are checkpoints, log compaction, and version checksum,
as they are essential for all basic table operations (e.g. reads and writes) to operate reliably.
All other maintenance operations such as the following are not allowed by default.
- [Log and other metadata files clean up](#metadata-cleanup).
- Data files cleanup, for example VACUUM.
- Data layout changes, for example OPTIMIZE and REORG.

## Creating and Dropping Catalog-managed Tables

The catalog and query engine ultimately dictate how to create and drop catalog-managed tables.

As one example, table creation often works in three phases:

1. An initial catalog operation to obtain a unique storage location which serves as an unnamed
   "staging" table
2. A table operation that physically initializes a new `catalogManaged`-enabled table at the staging
   location.
3. A final catalog operation that registers the new table with its intended name.

Delta clients would primarily be involved with the second step, but an implementation could choose
to combine the second and third steps so that a single catalog call registers the table as part of
the table's first commit.

As another example, dropping a table can be as simple as removing its name from the catalog (a "soft
delete"), followed at some later point by a "hard delete" that physically purges the data. The Delta
client would not be involved at all in this process, because no commits are made to the table.

## Catalog-managed Table Enablement

The `catalogManaged` table feature is supported and active when:
- The table is on Reader Version 3 and Writer Version 7.
- The table has a `protocol` action with `readerFeatures` and `writerFeatures` both containing the
  feature `catalogManaged`.

## Writer Requirements for Catalog-managed tables

When supported and active:

- Writers must discover and access the table using catalog calls, which happens _before_ the table's
  protocol is known. See [Table Discovery](#table-discovery) for more details.
- The [in-commit-timestamps](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#in-commit-timestamps)
  table feature must be supported and active.
- The `commitInfo` action must also contain a field `txnId` that stores a unique transaction
  identifier string
- Writers must follow the catalog's [commit protocol](#commit-protocol) and must not perform
  ordinary filesystem-based commits against the table.
- Writers must follow the catalog's [maintenance operation protocol](#maintenance-operations-on-catalog-managed-tables)

## Reader Requirements for Catalog-managed tables

When supported and active:

- Readers must discover the table using catalog calls, which happens before the table's protocol
  is known. See [Table Discovery](#table-discovery) for more details.
- Readers must contact the catalog for information about unpublished ratified commits.
- Readers must follow the rules described in the [Reading Catalog-managed Tables](#reading-catalog-managed-tables)
  section above. Notably
  - If the catalog said `v` is the latest version, clients must ignore any later versions that may
    have been published
  - When the catalog returns a ratified commit for version `v`, readers must use that
    catalog-supplied commit and ignore any published Delta file for version `v` that might also be
    present.

## Table Discovery

The requirements above state that readers and writers must discover and access the table using
catalog calls, which occurs _before_ the table's protocol is known. This raises an important
question: how can a client discover a `catalogManaged` Delta table without first knowing that it
_is_, in fact, `catalogManaged` (according to the protocol)?

To solve this, first note that, in practice, catalog-integrated engines already ask the catalog to
resolve a table name to its storage location during the name resolution step. This protocol
therefore encourages that the same name resolution step also indicate whether the table is
catalog-managed. Surfacing this at the very moment the catalog returns the path imposes no extra
round-trips, yet it lets the client decide — early and unambiguously — whether to follow the
`catalogManaged` read and write rules.

## Sample Catalog Client API

The following is an example of a possible API which a Java-based Delta client might require catalog
implementations to target:

```scala

interface CatalogManagedTable {
    /**
     * Commits the given set of `actions` to the given commit `version`.
     *
     * @param version The version we want to commit.
     * @param actions Actions that need to be committed.
     *
     * @return CommitResponse which has details around the new committed delta file.
     */
    def commit(
        version: Long,
        actions: Iterator[String]): CommitResponse

    /**
     * Retrieves a (possibly empty) suffix of ratified commits in the range [startVersion,
     * endVersion] for this table.
     * 
     * Some of these ratified commits may already have been published. Some of them may be staged,
     * in which case the staged commit file path is returned; others may be inline, in which case
     * the inline commit content is returned.
     * 
     * The returned commits are sorted in ascending version number and are contiguous.
     *
     * If neither start nor end version is specified, the catalog will return all available ratified
     * commits (possibly empty, if all commits have been published).
     *
     * In all cases, the response also includes the table's latest ratified commit version.
     *
     * @return GetCommitsResponse which contains an ordered list of ratified commits
     *         stored by the catalog, as well as table's latest commit version.
     */
    def getRatifiedCommits(
        startVersion: Option[Long],
        endVersion: Option[Long]): GetCommitsResponse
}
```

Note that the above is only one example of a possible Catalog Client API. It is also _NOT_ a catalog
API (no table discovery, ACL, create/drop, etc). The Delta protocol is agnostic to API details, and
the API surface Delta clients define should only cover the specific catalog capabilities that Delta
client needs to correctly read and write catalog-managed tables.

# Iceberg Compatibility V1

This table feature (`icebergCompatV1`) ensures that Delta tables can be converted to Apache Iceberg™ format, though this table feature does not implement or specify that conversion.

To support this feature:
- Since this table feature depends on Column Mapping, the table must be on Reader Version = 2, or it must be on Reader Version >= 3 and the feature `columnMapping` must exist in the `protocol`'s `readerFeatures`.
- The table must be on Writer Version 7.
- The feature `icebergCompatV1` must exist in the table `protocol`'s `writerFeatures`.

This table feature is enabled when the table property `delta.enableIcebergCompatV1` is set to `true`.

## Writer Requirements for IcebergCompatV1

When supported and active, writers must:
- Require that Column Mapping be enabled and set to either `name` or `id` mode
- Require that Deletion Vectors are not supported (and, consequently, not active, either). i.e., the `deletionVectors` table feature is not present in the table `protocol`.
- Require that partition column values are materialized into any Parquet data file that is present in the table, placed *after* the data columns in the parquet schema
- Require that all `AddFile`s committed to the table have the `numRecords` statistic populated in their `stats` field
- Block adding `Map`/`Array`/`Void` types to the table schema (and, thus, block writing them, too)
- Block replacing partitioned tables with a differently-named partition spec
  - e.g. replacing a table partitioned by `part_a INT` with partition spec `part_b INT` must be blocked
  - e.g. replacing a table partitioned by `part_a INT` with partition spec `part_a LONG` is allowed
- When the [Type Widening](#type-widening) table feature is supported, require that all type changes applied on the table are supported by [Iceberg V2](https://iceberg.apache.org/spec/#schema-evolution), based on the [Type Change Metadata](#type-change-metadata) recorded in the table schema.

# Iceberg Compatibility V2

This table feature (`icebergCompatV2`) ensures that Delta tables can be converted to Apache Iceberg™ format, though this table feature does not implement or specify that conversion.

To support this feature:
- Since this table feature depends on Column Mapping, the table must be on Reader Version = 2, or it must be on Reader Version >= 3 and the feature `columnMapping` must exist in the `protocol`'s `readerFeatures`.
- The table must be on Writer Version 7.
- The feature `icebergCompatV2` must exist in the table protocol's `writerFeatures`.

This table feature is enabled when the table property `delta.enableIcebergCompatV2` is set to `true`. 

## Writer Requirements for IcebergCompatV2

When this feature is supported and enabled, writers must:
- Require that Column Mapping be enabled and set to either `name` or `id` mode
- Require that the nested `element` field of ArrayTypes and the nested `key` and `value` fields of MapTypes be assigned 32 bit integer identifiers. These identifiers must be unique and different from those used in [Column Mapping](#column-mapping), and must be stored in the metadata of their nearest ancestor [StructField](#struct-field) of the Delta table schema. Identifiers belonging to the same `StructField` must be organized as a `Map[String, Long]` and stored in metadata with key `delta.columnMapping.nested.ids`. The keys of the map are "element", "key", or "value", prefixed by the physical name of the nearest ancestor StructField, separated by dots. The values are the identifiers. The keys for fields in nested arrays or nested maps are prefixed by their parents' key, separated by dots. An [example](#example-of-storing-identifiers-for-nested-fields-in-arraytype-and-maptype) is provided below to demonstrate how the identifiers are stored. These identifiers must be also written to the `field_id` field of the `SchemaElement` struct in the [Parquet Thrift specification](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) when writing parquet files.
- Require that IcebergCompatV1 is not active, which means either the `icebergCompatV1` table feature is not present in the table protocol or the table property `delta.enableIcebergCompatV1` is not set to `true`
- Require that Deletion Vectors are not active, which means either the `deletionVectors` table feature is not present in the table protocol or the table property `delta.enableDeletionVectors` is not set to `true`
- Require that partition column values be materialized when writing Parquet data files
- Require that all new `AddFile`s committed to the table have the `numRecords` statistic populated in their `stats` field
- Require writing timestamp columns as int64
- Require that the table schema contains only data types in the following allow-list: [`byte`, `short`, `integer`, `long`, `float`, `double`, `decimal`, `string`, `binary`, `boolean`, `timestamp`, `timestampNTZ`, `date`, `array`, `map`, `struct`].
- Block replacing partitioned tables with a differently-named partition spec
  - e.g. replacing a table partitioned by `part_a INT` with partition spec `part_b INT` must be blocked
  - e.g. replacing a table partitioned by `part_a INT` with partition spec `part_a LONG` is allowed
- When the [Type Widening](#type-widening) table feature is supported, require that all type changes applied on the table are supported by [Iceberg V2](https://iceberg.apache.org/spec/#schema-evolution), based on the [Type Change Metadata](#type-change-metadata) recorded in the table schema.

### Example of storing identifiers for nested fields in ArrayType and MapType
The following is an example of storing the identifiers for nested fields in `ArrayType` and `MapType`, of a table with the following schema,
```
|-- col1: array[array[int]] 
|-- col2: map[int, array[int]]    
|-- col3: map[int, struct]
                     |-- subcol1: array[int]
```
The identifiers for the nested fields are stored in the metadata as follows: 
```json
[
  {
    "name": "col1",
    "type": {
      "type": "array",
      "elementType": {
        "type": "array",
        "elementType": "int"
      }
    },
    "metadata": {
      "delta.columnMapping.id": 1,
      "delta.columnMapping.physicalName": "col-aaa",
      "delta.columnMapping.nested.ids": {
        "col-aaa.element": 100,
        "col-aaa.element.element": 101
      }
    }
  },
  {
    "name": "col2",
    "type": {
      "type": "map",
      "keyType": "int",
      "valueType": {
        "type": "array",
        "elementType": "int"
      }
    },
    "metadata": {
      "delta.columnMapping.id": 2,
      "delta.columnMapping.physicalName": "col-bbb",
      "delta.columnMapping.nested.ids": {
        "col-bbb.key": 102,
        "col-bbb.value": 103,
        "col-bbb.value.element": 104
      }
    }
  },
  {
    "name": "col3",
    "type": {
      "type": "map",
      "keyType": "int",
      "valueType": {
        "type": "struct",
        "fields": [
          {
            "name": "subcol1",
            "type": {
              "type": "array",
              "elementType": "int"
            },
            "metadata": {
              "delta.columnMapping.id": 4,
              "delta.columnMapping.physicalName": "col-ddd",
              "delta.columnMapping.nested.ids": {
                "col-ddd.element": 107
              }
            }
          }
        ]
      }
    },
    "metadata": {
      "delta.columnMapping.id": 3,
      "delta.columnMapping.physicalName": "col-ccc",
      "delta.columnMapping.nested.ids": {
        "col-ccc.key": 105,
        "col-ccc.value": 106
      }
    }
  }
]
```
# Timestamp without timezone (TimestampNtz)
This feature introduces a new data type, serialized in the schema as `timestamp_ntz`, to support timestamps without timezone information. For example: `1970-01-01 00:00:00`, or `1970-01-01 00:00:00.123456`.
The serialization method is described in Sections [Partition Value Serialization](#partition-value-serialization) and [Schema Serialization Format](#schema-serialization-format).

To support this feature:
- To have a column of TimestampNtz type in a table, the table must have Reader Version 3 and Writer Version 7. A feature name `timestampNtz` must exist in the table's `readerFeatures` and `writerFeatures`.


# V2 Checkpoint Table Feature
To support this feature:
- To add [V2 Checkpoints](#v2-spec) support to a table, the table must have Reader Version 3 and Writer Version 7. A feature name `v2Checkpoint` must exist in the table's `readerFeatures` and `writerFeatures`.

When supported:
- A table could use [uuid-named](#uuid-named-checkpoint) [V2 spec Checkpoints](#v2-spec) which must have [checkpoint metadata](#checkpoint-metadata) and may have [sidecar files](#sidecar-files) OR
- A table could use [classic](#classic-checkpoint) checkpoints which can follow [V1](#v1-spec) or [V2](#v2-spec) spec.
- A table must not use [multi-part checkpoints](#multi-part-checkpoint)

# Row Tracking

Row Tracking is a feature that allows the tracking of rows across multiple versions of a Delta table.
It enables this by exposing two metadata columns: Row IDs, which uniquely identify a row across multiple versions of a table,
and Row Commit Versions, which make it possible to check whether two rows with the same ID in two different versions of the table represent the same version of the row.

Row Tracking is defined to be **supported** or **enabled** on a table as follows:
- When the feature `rowTracking` exists in the table `protocol`'s `writerFeatures`, then we say that Row Tracking is **supported**.
  In this situation, writers must assign Row IDs and Commit Versions as long as `delta.rowTrackingSuspended` table property is absent or set to false. However, they cannot yet be relied upon to be present in the table.
  When Row Tracking is supported but not yet enabled writers cannot preserve Row IDs and Commit Versions.
- When additionally the table property `delta.enableRowTracking` is set to `true`, then we say that Row Tracking is **enabled**.
  In this situation, Row IDs and Row Commit versions can be relied upon to be present in the table for all rows.
  When Row Tracking is enabled writers are expected to preserve Row IDs and Commit Versions.
- When the table property `delta.rowTrackingSuspended` is set to true, writers should suspend the assignment of Row IDs and Commit Versions.
  Table property `delta.rowTrackingSuspended` should not be enabled together with table property `delta.enableRowTracking`.

Enablement:
- The table must be on Writer Version 7.
- The feature `rowTracking` must exist in the table `protocol`'s `writerFeatures`. The feature `domainMetadata` is required in the table `protocol`'s `writerFeatures`.
- The table property `delta.enableRowTracking` must be set to `true`.
- The table property `delta.rowTrackingSuspended` should be absent or set to `false`.

## Row IDs

Delta provides Row IDs. Row IDs are integers that are used to uniquely identify rows within a table.
Every row has two Row IDs:

- A **fresh** or unstable **Row ID**.
  This ID uniquely identifies the row within one version of the table.
  The fresh ID of a row may change every time the table is updated, even for rows that are not modified. E.g. when a row is copied unchanged during an update operation, it will get a new fresh ID. Fresh IDs can be used to identify rows within one version of the table, e.g. for identifying matching rows in self joins.
- A **stable Row ID**.
  This ID uniquely identifies the row across versions of the table and across updates.
  When a row is inserted, it is assigned a new stable Row ID that is equal to the fresh Row ID.
  When a row is updated or copied, the stable Row ID for this row is preserved.
  When a row is restored (i.e. the table is restored to an earlier version), its stable Row ID is restored as well.

The fresh and stable Row IDs are not required to be equal.

Row IDs are stored in two ways:

- **Default generated Row IDs** use the `baseRowId` field stored in `add` and `remove` actions to generate fresh Row IDs.
  The default generated Row IDs for data files are calculated by adding the `baseRowId` of the file in which a row is contained to the (physical) position (index) of the row within the file.
  Default generated Row IDs require little storage overhead but are reassigned every time a row is updated or moved to a different file (for instance when a row is contained in a file that is compacted by OPTIMIZE).

- **Materialized Row IDs** are stored in a column in the data files.
  This column is hidden from readers and writers, i.e. it is not part of the `schemaString` in the table's `metaData`.
  Instead, the name of this column can be found in the value for the `delta.rowTracking.materializedRowIdColumnName` key in the `configuration` of the table's `metaData` action.
  This column may contain `null` values meaning that the corresponding row has no materialized Row ID. This column may be omitted if all its values are `null` in the file.
  Materialized Row IDs provide a mechanism for writers to preserve stable Row IDs for rows that are updated or copied.

The fresh Row ID of a row is equal to the default generated Row ID. The stable Row ID of a row is equal to the materialized Row ID of the row when that column is present and the value is not NULL, otherwise it is equal to the default generated Row ID.

When Row Tracking is enabled:
- Default generated Row IDs must be assigned to all existing rows.
  This means in particular that all files that are part of the table version that sets the table property `delta.enableRowTracking` to `true` must have `baseRowId` set.
  A backfill operation may be required to commit `add` and `remove` actions with the `baseRowId` field set for all data files before the table property `delta.enableRowTracking` can be set to `true`.

## Row Commit Versions

Row Commit Versions provide versioning of rows.

- **Fresh** or unstable **Row Commit Versions** can be used to identify the first commit version in which the `add` action containing the row was committed.
  The fresh Commit Version of a row may change every time the table is updated, even for rows that are not modified. E.g. when a row is copied unchanged during an update operation, it will get a new fresh Commit Version.
- **Stable Row Commit Versions** identify the last commit version in which the row (with the same ID) was either inserted or updated.
  When a row is inserted or updated, it is assigned the commit version number of the log entry containing the `add` entry with the new row.
  When a row is copied, the stable Row Commit Version for this row is preserved.
  When a row is restored (i.e. the table is restored to an earlier version), its stable Row Commit Version is restored as well.

The fresh and stable Row Commit Versions are not required to be equal.

Commit Versions are stored in two ways:

- **Default generated Row Commit Versions** use the `defaultRowCommitVersion` field in `add` and `remove` actions.
  Default generated Row Commit Versions require little storage overhead but are reassigned every time a row is updated or moved to a different file (for instance when a row is contained in a file that is compacted by OPTIMIZE).

- **Materialized Row Commit Versions** are stored in a column in the data files.
  This column is hidden from readers and writers, i.e. it is not part of the `schemaString` in the table's `metaData`.
  Instead, the name of this column can be found in the value for the `delta.rowTracking.materializedRowCommitVersionColumnName` key in the `configuration` of the table's `metaData` action.
  This column may contain `null` values meaning that the corresponding row has no materialized Row Commit Version. This column may be omitted if all its values are `null` in the file.
  Materialized Row Commit Versions provide a mechanism for writers to preserve Row Commit Versions for rows that are copied.

The fresh Row Commit Version of a row is equal to the default generated Row Commit version.
The stable Row Commit Version of a row is equal to the materialized Row Commit Version of the row when that column is present and the value is not NULL, otherwise it is equal to the default generated Commit Version.

## Reader Requirements for Row Tracking

When Row Tracking is enabled (when the table property `delta.enableRowTracking` is set to `true`), then:
- When Row IDs are requested, readers must reconstruct stable Row IDs as follows:
  1. Readers must use the materialized Row ID if the column determined by `delta.rowTracking.materializedRowIdColumnName` is present in the data file and the column contains a non `null` value for a row.
  2. Otherwise, readers must use the default generated Row ID of the `add` or `remove` action containing the row in all other cases.
     I.e. readers must add the index of the row in the file to the `baseRowId` of the `add` or `remove` action for the file containing the row.
- When Row Commit Versions are requested, readers must reconstruct them as follows:
  1. Readers must use the materialized Row Commit Versions if the column determined by `delta.rowTracking.materializedRowCommitVersionColumnName` is present in the data file and the column contains a non `null` value for a row.
  2. Otherwise, Readers must use the default generated Row Commit Versions of the `add` or `remove` action containing the row in all other cases.
     I.e. readers must use the `defaultRowCommitVersion` of the `add` or `remove` action for the file containing the row.
- Readers cannot read Row IDs and Row Commit Versions while reading change data files from `cdc` actions.

## Writer Requirements for Row Tracking

When Row Tracking is supported (when the `writerFeatures` field of a table's `protocol` action contains `rowTracking`) and Row Tracking is not suspended (when `delta.rowTrackingSuspended` table property is absent or set to false), then:
- Writers must assign unique fresh Row IDs to all rows that they commit.
  - Writers must set the `baseRowId` field in all `add` actions that they commit so that all default generated Row IDs are unique in the table version.
    Writers must never commit duplicate Row IDs in the table in any version.
  - Writers must set the `baseRowId` field in recommitted and checkpointed `add` actions and `remove` actions to the `baseRowId` value (if present) of the last committed `add` action with the same `path`.
  - Writers must track the high water mark, i.e. the highest fresh row id assigned.
    - The high water mark must be stored in a `domainMetadata` action with `delta.rowTracking` as the `domain`
      and a `configuration` containing a single key-value pair with `rowIdHighWaterMark` as the key and the highest assigned fresh row id as the value.
    - Writers must include a `domainMetadata` for `delta.rowTracking` whenever they assign new fresh Row IDs that are higher than `rowIdHighWaterMark` value of the current `domainMetadata` for `delta.rowTracking`.
      The `rowIdHighWaterMark` value in the `configuration` of this `domainMetadata` action must always be equal to or greater than the highest fresh Row ID committed so far.
      Writers can either commit this `domainMetadata` in the same commit, or they can reserve the fresh Row IDs in an earlier commit.
    - Writers must set the `baseRowId` field to a value that is higher than the row id high water mark.
- Writer must assign fresh Row Commit Versions to all rows that they commit.
  - Writers must set the `defaultRowCommitVersion` field in new `add` actions to the version number of the log enty containing the `add` action.
  - Writers must set the `defaultRowCommitVersion` field in recommitted and checkpointed `add` actions and `remove` actions to the `defaultRowCommitVersion` of the last committed `add` action with the same `path`.

On the other hand, when Row Tracking is supported but suspended (table property `delta.rowTrackingSuspended` is set to `true`), writers should not assign the `baseRowId` or the `defaultRowCommitVersion`.

Writers can enable Row Tracking by setting `delta.enableRowTracking` to `true` in the `configuration` of the table's `metaData`.
This is only allowed if the following requirements are satisfied:
- The feature `rowTracking` has been added to the `writerFeatures` field of a table's `protocol` action either in the same version of the table or in an earlier version of the table.
- The column name for the materialized Row IDs and Row Commit Versions have been assigned and added to the `configuration` in the table's `metaData` action using the keys `delta.rowTracking.materializedRowIdColumnName` and `delta.rowTracking.materializedRowCommitVersionColumnName` respectively.
  - The assigned column names must be unique. They must not be equal to the name of any other column in the table's schema.
    The assigned column names must remain unique in all future versions of the table.
    If [Column Mapping](#column-mapping) is enabled, then the assigned column name must be distinct from the physical column names of the table.
- The `baseRowId` and `defaultRowCommitVersion` fields are set for all active `add` actions in the version of the table in which `delta.enableRowTracking` is set to `true`.
- If the `baseRowId` and `defaultRowCommitVersion` fields are not set in some active `add` action in the table, then writers must first commit new `add` actions that set these fields to replace the `add` actions that do not have these fields set.
  This can be done in the commit that sets `delta.enableRowTracking` to `true` or in an earlier commit.
  The assigned `baseRowId` and `defaultRowCommitVersion` values must satisfy the same requirements as when assigning fresh Row IDs and fresh Row Commit Versions respectively.
Furthermore, writers should also verify table property `delta.rowTrackingSuspended` is absent or set to false before enabling Row Tracking.

When Row Tracking is enabled (when the table property `delta.enableRowTracking` is set to `true`), then:
- Writers must assign stable Row IDs to all rows.
  - Stable Row IDs must be unique within a version of the table and must not be equal to the fresh Row IDs of other rows in the same version of the table.
  - Writers should preserve the stable Row IDs of rows that are updated or copied using materialized Row IDs.
    - The preserved stable Row ID (i.e. a stable Row ID that is not equal to the fresh Row ID of the same physical row) should be equal to the stable Row ID of the same logical row before it was updated or copied.
    - Materialized Row IDs must be written to the column determined by `delta.rowTracking.materializedRowIdColumnName` in the `configuration` of the table's `metaData` action.
      The value in this column must be set to `NULL` for stable Row IDs that are not preserved.
- Writers must assign stable Row Commit Versions to all rows.
  - Writers should preserve the stable Row Commit Versions of rows that are copied (but not updated) using materialized Row Commit Versions.
    - The preserved stable Row Commit Version (i.e. a stable Row Commit Version that is not equal to the fresh Row Commit Version of the same physical row) should be equal to the stable Commit Version of the same logical row before it was copied.
    - Materialized Row Commit Versions must be written to the column determined by `delta.rowTracking.materializedRowCommitVersionColumnName` in the `configuration` of the table's `metaData` action.
      The value in this column must be set to `NULL` for stable Row Commit Versions that are not preserved (i.e. that are equal to the fresh Row Commit Version).
- Writers should set `delta.rowTracking.preserved` in the `tags` of the `commitInfo` action to `true` whenever all the stable Row IDs of rows that are updated or copied and all the stable Row Commit Versions of rows that are copied were preserved.
  In particular, writers should set `delta.rowTracking.preserved` in the `tags` of the `commitInfo` action to `true` if no rows are updated or copied.
  Writers should set that flag to false otherwise.

# VACUUM Protocol Check

The `vacuumProtocolCheck` ReaderWriter feature ensures consistent application of reader and writer protocol checks during `VACUUM` operations, addressing potential protocol discrepancies and mitigating the risk of data corruption due to skipped writer checks.

Enablement:
- The table must be on Writer Version 7 and Reader Version 3.
- The feature `vacuumProtocolCheck` must exist in the table `protocol`'s `writerFeatures` and `readerFeatures`.

## Writer Requirements for Vacuum Protocol Check

This feature affects only the VACUUM operations; standard commits remain unaffected.

Before performing a VACUUM operation, writers must ensure that they check the table's write protocol. This is most easily implemented by adding an unconditional write protocol check for all tables, which removes the need to examine individual table properties.

Writers that do not implement VACUUM do not need to change anything and can safely write to tables that enable the feature.

## Reader Requirements for Vacuum Protocol Check

For tables with Vacuum Protocol Check enabled, readers don’t need to understand or change anything new; they just need to acknowledge the feature exists.

Making this feature a ReaderWriter feature (rather than solely a Writer feature) ensures that:
- Older vacuum implementations, which only performed the Reader protocol check and lacked the Writer protocol check, will begin to fail if the table has `vacuumProtocolCheck` enabled. This change allows future writer features to have greater flexibility and safety in managing files within the table directory, eliminating the risk of older Vacuum implementations (that lack the Writer protocol check) accidentally deleting relevant files.

# Clustered Table

The Clustered Table feature facilitates the physical clustering of rows that share similar values on a predefined set of clustering columns.
This enhances query performance when selective filters are applied to these clustering columns through data skipping.
Clustering columns can be specified during the initial creation of a table, or they can be added later, provided that the table doesn't have partition columns.

A table is defined as a clustered table through the following criteria:
- When the feature `clustering` exists in the table `protocol`'s `writerFeatures`, then we say that the table is a clustered table.
  The feature `domainMetadata` is required in the table `protocol`'s `writerFeatures`.

Enablement:
- The table must be on Writer Version 7.
- The feature `clustering` must exist in the table `protocol`'s `writerFeatures`, either during its creation or at a later stage, provided the table does not have partition columns.

## Writer Requirements for Clustered Table

When the Clustered Table is supported (when the `writerFeatures` field of a table's `protocol` action contains `clustering`), then:
- Writers must track clustering column names in a `domainMetadata` action with `delta.clustering` as the `domain` and a `configuration` containing all clustering column names.
  If [Column Mapping](#column-mapping) is enabled, the physical column names should be used.
- Writers must write out [per-file statistics](#per-file-statistics) and per-column statistics for clustering columns in `add` action. 
  If a new column is included in the clustering columns list, it is required for all table files to have statistics for these added columns.
- When a clustering implementation clusters files, writers must set the name of the clustering implementation in the `clusteringProvider` field when adding `add` actions for clustered files.
  - By default, a clustering implementation must only recluster files that have the field `clusteringProvider` set to the name of the same clustering implementation, or to the names of other clustering implementations that are superseded by the current clustering implementation. In addition, a clustering implementation may cluster any files with an unset `clusteringProvider` field (i.e., unclustered files).
  - Writer is not required to cluster a specific file at any specific moment.
  - A clustering implementation is free to add additional information such as adding a new user-controlled metadata domain to keep track of its metadata.
- Writers must not define clustered and partitioned table at the same time.

The following is an example for the `domainMetadata` action definition of a table that leverages column mapping.
```json
{
  "domainMetadata": {
    "domain": "delta.clustering",
    "configuration": "{\"clusteringColumns\":[[\"col-daadafd7-7c20-4697-98f8-bff70199b1f9\"], [\"col-5abe0e80-cf57-47ac-9ffc-a861a3d1077e\"]]}",
    "removed": false
  }
}
```
The example above converts `configuration` field into JSON format, including escaping characters. Here's how it looks in plain JSON for better understanding.
```json
{
  "clusteringColumns": [
    ["col-daadafd7-7c20-4697-98f8-bff70199b1f9"],
    ["col-5abe0e80-cf57-47ac-9ffc-a861a3d1077e"]
  ]
}
```
Each entry in `clusteringColumns` is the name path of a clustering column: a single segment for a top-level column, and multiple segments for a nested column (for example, `["user", "address", "city"]`). If [Column Mapping](#column-mapping) is enabled, physical names are used for each segment.


# Variant Data Type

This feature enables support for the `variant` data type, which stores semi-structured data.
The schema serialization method is described in [Schema Serialization Format](#schema-serialization-format).

To support this feature:
- The table must be on Reader Version 3 and Writer Version 7
- The feature `variantType` must exist in the table `protocol`'s `readerFeatures` and `writerFeatures`.
- The feature `variantShredding` may also exist in the table `protocol`'s `readerFeatures` and `writerFeatures` (see [Variant Shredding](#variant-shredding)).

## Example JSON-Encoded Delta Table Schema with Variant types

```
{
  "type" : "struct",
  "fields" : [ {
    "name" : "raw_data",
    "type" : "variant",
    "nullable" : true,
    "metadata" : { }
  }, {
    "name" : "variant_array",
    "type" : {
      "type" : "array",
      "elementType" : {
        "type" : "variant"
      },
      "containsNull" : false
    },
    "nullable" : false,
    "metadata" : { }
  } ]
}
```

## Variant data in Parquet

The Variant data type is logically represented as two binary encoded values, according to the [Parquet Variant binary encoding specification](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md).
The two binary values are named `value` and `metadata`.

In parquet files, Variant can be represented in a "[shredded](https://github.com/apache/parquet-format/blob/master/VariantShredding.md)" format or an "[unshredded](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md)" format. Tables containing "shredded" variants must also support the [Variant Shredding](#variant-shredding) feature.

When writing unshredded Variant data to parquet files, the Variant data is written as a single Parquet struct, with the following fields:

Struct field name | Parquet primitive type | Description
-|-|-
value | binary | The binary-encoded Variant value, as described in Variant binary encoding specification.
metadata | binary | The binary-encoded Variant metadata, as described in Variant binary encoding specification.

The parquet struct must include the two struct fields `value` and `metadata`.
Supported writers must write the two binary fields, and supported readers must read the two binary fields.

## Writer Requirements for Variant Data Type

When Variant type is supported but Variant shredding is not supported (`writerFeatures` field of a table's `protocol` action contains `variantType` but does not contain `variantShredding`), writers:
- must write a column of type `variant` to parquet in the "unshredded" representation as a struct containing the fields `value` and `metadata` and storing values that conform to the Variant binary encoding specification.

## Reader Requirements for Variant Data Type

When Variant type is supported but Variant shredding is not supported (`readerFeatures` field of a table's `protocol` action contains `variantType` but does not contain `variantShredding`), readers:
- must recognize and tolerate a `variant` data type in a Delta schema.
- must use the correct physical schema (struct-of-binary, with fields `value` and `metadata`) when reading a Variant data type from file.
- must make the column available to the engine:
    - [Recommended] Expose and interpret the struct-of-binary as a single Variant field in accordance with the Parquet Variant binary encoding specification.
    - [Alternate] Expose the raw physical struct-of-binary, e.g. if the engine does not support Variant.
    - [Alternate] Convert the struct-of-binary to a string, and expose the string representation, e.g. if the engine does not support Variant.

## Compatibility with other Delta Features

Feature | Support for Variant Data Type
-|-
Partition Columns | **Supported:** A Variant column is allowed to be a non-partitioned column of a partitioned table. <br/> **Unsupported:** Variant is not a comparable data type, so it cannot be included in a partition column.
Clustered Tables | **Supported:** A Variant column is allowed to be a non-clustering column of a clustered table. <br/> **Unsupported:** Variant is not a comparable data type, so it cannot be included in a clustering column.
Delta Column Statistics | **Supported:** A Variant column supports the `nullCount` statistic. <br/> **Conditionally Supported:** A Variant column supports `minValues` and `maxValues` statistics if the table also enables the Variant shredding feature (see [Statistics for Variant Columns](#statistics-for-variant-columns)).
Generated Columns | **Supported:** A Variant column is allowed to be used as a source in a generated column expression, as long as the Variant type is not the result type of the generated column expression. <br/> **Unsupported:** The Variant data type is not allowed to be the result type of a generated column expression.
Delta CHECK Constraints | **Supported:** A Variant column is allowed to be used for a CHECK constraint expression.
Default Column Values | **Supported:** A Variant column is allowed to have a default column value.
Change Data Feed | **Supported:** A table using the Variant data type is allowed to enable the Delta Change Data Feed.

# Variant Shredding

This feature enables support for shredding of the Variant data type, to store and query Variant data more efficiently.
Shredding a Variant value takes paths from the Variant value, and stores them as typed columns in the file.
The shredding does not duplicate data, so if a value is stored in the typed column, it is removed from the Variant binary.
Storing Variant values as typed columns is faster to access, and enables data skipping with statistics.

The `variantShredding` feature depends on the `variantType` feature. When variant shredding is supported, `variantShredding` and `variantType` must be present in the table `protocol`'s `readerFeatures` and `writerFeatures`.

Tables supporting Variant Shredding may also contain parquet files containing Variants represented in the "unshredded" format, and individual files may freely mix shredded and unshredded Variant columns.

## Enablement
- The table must be on Reader Version 3 and Writer Version 7.
- The feature `variantType` must exist in the table `protocol`'s `readerFeatures` and `writerFeatures`.
- The feature `variantShredding` must exist in the table `protocol`'s `readerFeatures` and `writerFeatures`.
- The table property `delta.enableVariantShredding` must be set to `true`.

If `delta.enableVariantShredding` is missing or has any value other than `true`, the feature is only supported, not enabled. This means that new files may not be written with shredded variant but existing files in the table may contain shredded variant if the table only supports variant shredding.

## Shredded Variant data in Parquet

Shredded Variant data is stored according to the [Parquet Variant Shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).
The shredded Variant data written to parquet files is written as a single Parquet struct, with the following fields:

Struct field name | Parquet primitive type | Description
-|-|-
metadata | binary | (required) The binary-encoded Variant metadata, as described in [Parquet Variant binary encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md)
value | binary | (optional) The binary-encoded Variant value, as described in Parquet Variant binary encoding.
typed_value | * | (optional) This can be any Parquet type representing the data stored in the Variant, so long as the shredding scheme adheres to the Parquet Variant Shredding specification.

## Writer Requirements for Variant Shredding

When Variant shredding is enabled (the `delta.enableVariantShredding` table property set to `true` and `variantShredding` is present in the table `protocol`'s `writerFeatures` and `readerFeatures`), writers:
- can choose to shred a Variant column according to the [Parquet Variant Shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md). In this case, writers are free to write variant columns in the "unshredded" format in parquet files, or write parquet files containing a mix of shredded and unshredded variant columns.

Writers must ensure the `variantShredding` table feature is present in the table protocol's `writerFeatures` and `readerFeatures` when enabling variant shredding (setting the `delta.enableVariantShredding` table property to `true`). This ensures that `delta.enableVariantShredding = true` implies that the table supports and variant enables shredding.

When Variant shredding is not enabled (the `delta.enableVariantShredding` table property is absent or is set to any value other than `true`),  column of type `variant` must not be written as a shredded Variant, but as an unshredded Variant.

## Reader Requirements for Variant Shredding

When Variant Shredding is supported (`readerFeatures` field of a table's `protocol` action contains `variantShredding`), readers:
- must recognize and tolerate a `variant` data type in a Delta schema.
- must recognize and correctly process a parquet schema that is either unshredded (only `metadata` and `value` struct fields) or shredded (`metadata`, optional `value`, and optional `typed_value` struct fields) when reading Variant data from files.

# In-Commit Timestamps

The In-Commit Timestamps writer feature strongly associates a monotonically increasing timestamp with each commit by storing it in the commit's metadata.

Enablement:
- The table must be on Writer Version 7.
- The feature `inCommitTimestamp` must exist in the table `protocol`'s `writerFeatures`.
- The table property `delta.enableInCommitTimestamps` must be set to `true`.

## Writer Requirements for In-Commit Timestamps

When In-Commit Timestamps is enabled, then:
1. Writers must write the `commitInfo` (see [Commit Provenance Information](#commit-provenance-information)) action in the commit.
2. The `commitInfo` action must be the first action in the commit.
3. The `commitInfo` action must include a field named `inCommitTimestamp`, of type `long` (see [Primitive Types](#primitive-types)), which represents the time (in milliseconds since the Unix epoch) when the commit is considered to have succeeded. It is the larger of two values:
   - The time, in milliseconds since the Unix epoch, at which the writer attempted the commit
   - One millisecond later than the previous commit's `inCommitTimestamp`
4. If the table has commits from a period when this feature was not enabled, provenance information around when this feature was enabled must be tracked in table properties:
   - The property `delta.inCommitTimestampEnablementVersion` must be used to track the version of the table when this feature was enabled.
   - The property `delta.inCommitTimestampEnablementTimestamp` must be the same as the `inCommitTimestamp` of the commit when this feature was enabled.
5. The `inCommitTimestamp` of the commit that enables this feature must be greater than the file modification time of the immediately preceding commit.

## Recommendations for Readers of Tables with In-Commit Timestamps

For tables with In-Commit timestamps enabled, readers should use the `inCommitTimestamp` as the commit timestamp for operations like time travel and [`DESCRIBE HISTORY`](https://docs.delta.io/latest/delta-utility.html#retrieve-delta-table-history).
If a table has commits from a period before In-Commit timestamps were enabled, the table properties `delta.inCommitTimestampEnablementVersion` and `delta.inCommitTimestampEnablementTimestamp` would be set and can be used to identify commits that don't have `inCommitTimestamp`.
To correctly determine the commit timestamp for these tables, readers can use the following rules:
1. For commits with version >= `delta.inCommitTimestampEnablementVersion`, readers should use the `inCommitTimestamp` field of the `commitInfo` action.
2. For commits with version < `delta.inCommitTimestampEnablementVersion`, readers should use the file modification timestamp.

Furthermore, when attempting timestamp-based time travel where table state must be fetched as of `timestamp X`, readers should use the following rules:
1. If `timestamp X` >= `delta.inCommitTimestampEnablementTimestamp`, only table versions >= `delta.inCommitTimestampEnablementVersion` should be considered for the query.
2. Otherwise, only table versions less than `delta.inCommitTimestampEnablementVersion` should be considered for the query.

# Type Widening

The Type Widening feature enables changing the type of a column or field in an existing Delta table to a wider type.

The supported type changes are:
- Integer widening:
  - `Byte` -> `Short` -> `Int` -> `Long`
- Floating-point widening:
  - `Float` -> `Double`
  - `Byte`, `Short` or `Int` -> `Double`
- Date widening:
  - `Date` -> `Timestamp without timezone`
- Decimal widening - `p` and `s` denote the decimal precision and scale respectively.
  - `Decimal(p, s)` -> `Decimal(p + k1, s + k2)` where `k1 >= k2 >= 0`.
  - `Byte`, `Short` or `Int` -> `Decimal(10 + k1, k2)` where `k1 >= k2 >= 0`.
  - `Long` -> `Decimal(20 + k1, k2)` where `k1 >= k2 >= 0`.

Note: changing a `void` column to another type does not require the Type Widening feature; see [Void Type](#void-type).

To support this feature:
- The table must be on Reader version 3 and Writer Version 7.
- The feature `typeWidening` must exist in the table `protocol`'s `readerFeatures` and `writerFeatures`, either during its creation or at a later stage.

When supported:
 - A table may have a metadata property `delta.enableTypeWidening` in the Delta schema set to `true`. Writers must reject widening type changes when this property isn't set to `true`.
 - The `metadata` for a column or field in the table schema may contain the key `delta.typeChanges` storing a history of type changes for that column or field.

### Type Change Metadata

Type changes applied to a table are recorded in the table schema and stored in the `metadata` of their nearest ancestor [StructField](#struct-field) using the key `delta.typeChanges`.
The value for the key `delta.typeChanges` must be a JSON list of objects, where each object contains the following fields:
Field Name | optional/required | Description
-|-|-
`fromType`| required | The type of the column or field before the type change.
`toType`| required | The type of the column or field after the type change.
`fieldPath`| optional | When updating the type of a map key/value or array element only: the path from the struct field holding the metadata to the map key/value or array element that was updated.

The `fieldPath` value is "key", "value" and "element"  when updating resp. the type of a map key, map value and array element.
The `fieldPath` value for nested maps and nested arrays are prefixed by their parents' path, separated by dots.

The following is an example for the definition of a column that went through two type changes:
```json
{
    "name" : "e",
    "type" : "long",
    "nullable" : true,
    "metadata" : { 
      "delta.typeChanges": [
        {
          "fromType": "short",
          "toType": "integer"
        },
        {
          "fromType": "integer",
          "toType": "long"
        }
      ]
    }
  }
```

The following is an example for the definition of a column after changing the type of a map key:
```json
{
    "name" : "e",
    "type" : {
      "type": "map",
      "keyType": "double",
      "valueType": "integer",
      "valueContainsNull": true
    },
    "nullable" : true,
    "metadata" : { 
      "delta.typeChanges": [
        {
          "fromType": "float",
          "toType": "double",
          "fieldPath": "key"
        }
      ]
    }
  }
```

The following is an example for the definition of a column after changing the type of a map value nested in an array:
```json
{
    "name" : "e",
    "type" : {
      "type": "array",
      "elementType": {
        "type": "map",
        "keyType": "string",
        "valueType": "decimal(10, 4)",
        "valueContainsNull": true
      },
      "containsNull": true
    },
    "nullable" : true,
    "metadata" : { 
      "delta.typeChanges": [
        {
          "fromType": "decimal(6, 2)",
          "toType": "decimal(10, 4)",
          "fieldPath": "element.value"
        }
      ]
    }
  }
```

## Writer Requirements for Type Widening

When Type Widening is supported (when the `writerFeatures` field of a table's `protocol` action contains `typeWidening`), then:
- Writers must reject applying any unsupported type change.
- Writers must reject applying type changes not supported by [Iceberg V2](https://iceberg.apache.org/spec/#schema-evolution)
  when either the [Iceberg Compatibility V1](#iceberg-compatibility-v1) or [Iceberg Compatibility V2](#iceberg-compatibility-v2) table feature is supported:
  - `Byte`, `Short` or `Int` -> `Double`
  - `Date`  -> `Timestamp without timezone`
  - Decimal scale increase
  - `Byte`, `Short`, `Int` or `Long` -> `Decimal`
- Writers must record type change information in the `metadata` of the nearest ancestor [StructField](#struct-field). See [Type Change Metadata](#type-change-metadata).
- Writers must preserve the `delta.typeChanges` field in the metadata fields in the schema when the table schema is updated.
- Writers may remove the `delta.typeChanges` metadata in the table schema if all data files use the same field types as the table schema.

When Type Widening is enabled (when the table property `delta.enableTypeWidening` is set to `true`), then:
- Writers should allow updating the table schema to apply a supported type change to a column, struct field, map key/value or array element.

When removing the Type Widening table feature from the table, in the version that removes `typeWidening` from the `writerFeatures` and `readerFeatures` fields of the table's `protocol` action:
- Writers must ensure no `delta.typeChanges` metadata key is present in the table schema. This may require rewriting existing data files to ensure that all data files use the same field types as the table schema in order to fulfill the requirement to remove type widening metadata.
- Writers must ensure that the table property `delta.enableTypeWidening` is not set.

## Reader Requirements for Type Widening
When Type Widening is supported (when the `readerFeatures` field of a table's `protocol` action contains `typeWidening`), then:
- Readers must allow reading data files written before the table underwent any supported type change, and must convert such values to the current, wider type.
- Readers must validate that they support all type changes in the `delta.typeChanges` field in the table schema for the table version they are reading and fail when finding any unsupported type change.

# Additional Requirements for Writers
This section documents additional requirements that writers must follow in order to preserve some of the higher level guarantees that Delta provides.

## Creation of New Log Entries
 - Writers MUST never overwrite an existing log entry. When ever possible they should use atomic primitives of the underlying filesystem to ensure concurrent writers do not overwrite each other's entries.

## Consistency Between Table Metadata and Data Files
 - Any data file column that exists in the table schema MUST have the same type (except as allowed by the [Type Widening](#type-widening) table feature, if enabled).
 - Values for all partition columns present in the schema MUST be present for all files in the table.
 - Columns present in the schema of the table MAY be missing from data files. Readers SHOULD fill these missing columns in with `null`.

## Delta Log Entries
- A single log entry MUST NOT include more than one action that reconciles with each other.
  - Add / Remove actions with the same `(path, DV)` tuple.
  - More than one Metadata action
  - More than one protocol action
  - More than one SetTransaction with the same `appId`

## Checkpoints
Each row in the checkpoint corresponds to a single action. The checkpoint **must** contain all information regarding the following actions:
 * The [protocol version](#Protocol-Evolution)
 * The [metadata](#Change-Metadata) of the table
 * Files that have been [added](#Add-File-and-Remove-File) and not yet removed
 * Files that were recently [removed](#Add-File-and-Remove-File) and have not yet expired
 * [Transaction identifiers](#Transaction-Identifiers)
 * [Domain Metadata](#Domain-Metadata) that have not been removed (i.e. excluding tombstones with `removed=true`)
 * [Checkpoint Metadata](#checkpoint-metadata) - Requires [V2 checkpoints](#v2-spec)
 * [Sidecar File](#sidecar-files) - Requires [V2 checkpoints](#v2-spec)

All of these actions are stored as their individual columns in parquet as struct fields. Any missing column should be treated as null.

Checkpoints must not preserve [commit provenance information](#commit-provenance-information) nor [change data](#add-cdc-file) actions.

Within the checkpoint, the `add` struct may or may not contain the following columns based on the configuration of the table:
 - partitionValues_parsed: In this struct, the column names correspond to the partition columns and the values are stored in their corresponding data type. This is a required field when the table is partitioned and the table property `delta.checkpoint.writeStatsAsStruct` is set to `true`. If the table is not partitioned, this column can be omitted. For example, for partition columns `year`, `month` and `event` with data types `int`, `int` and `string` respectively, the schema for this field will look like:

 ```
|-- add: struct
|    |-- partitionValues_parsed: struct
|    |    |-- year: int
|    |    |-- month: int
|    |    |-- event: string
 ```

 - stats: Column level statistics can be stored as a JSON string in the checkpoint. This field needs to be written when statistics are available and the table property: `delta.checkpoint.writeStatsAsJson` is set to `true` (which is the default). When this property is set to `false`, this field should be omitted from the checkpoint.
 - stats_parsed: The stats can be stored in their [original format](#Per-file-Statistics). This field needs to be written when statistics are available and the table property: `delta.checkpoint.writeStatsAsStruct` is set to `true`. When this property is set to `false` (which is the default), this field should be omitted from the checkpoint.

Within the checkpoint, the `remove` struct does not contain the `stats` and `tags` fields because the `remove` actions stored in checkpoints act only as tombstones for VACUUM operations, and VACUUM tombstones do not require `stats` or `tags`. These fields are only stored in Delta JSON commit files.

Refer to the [appendix](#checkpoint-schema) for an example on the schema of the checkpoint.

Delta supports two checkpoint specs and three kind of checkpoint naming schemes.

### Checkpoint Specs
Delta supports following two checkpoint specs:

#### V2 Spec
This checkpoint spec allows putting [add and remove file](#Add-File-and-Remove-File) in the
[sidecar files](#sidecar-files). This spec can be used only when [v2 checkpoint table feature](#v2-checkpoint-table-feature) is enabled.
Checkpoints following V2 spec have the following structure:
- Each v2 spec checkpoint includes exactly one [Checkpoint Metadata](#checkpoint-metadata) action.
- Remaining rows in the V2 spec checkpoint refer to the other actions mentioned [here](#checkpoints-1)
- All the non-file actions i.e. all actions except [add and remove file](#Add-File-and-Remove-File)
must be part of the v2 spec checkpoint itself.
- A writer could choose to include the [add and remove file](#Add-File-and-Remove-File) action in the
V2 spec Checkpoint or they could write the [add and remove file](#Add-File-and-Remove-File) actions in
separate [sidecar files](#sidecar-files). These sidecar files will then be referenced in the V2 spec checkpoint.
All sidecar files reside in the `_delta_log/_sidecars` directory.
- A V2 spec Checkpoint could reference zero or more [sidecar file actions](#sidecar-file-information).

Note: A V2 spec Checkpoint can either have all the [add and remove file](#Add-File-and-Remove-File) actions
embedded inside itself or all of them should be in [sidecar files](#sidecar-files). Having partial
add and remove file actions in V2 Checkpoint and partial entries in sidecar files is not allowed.

After producing a V2 spec checkpoint, a writer can choose to embed some or all of the V2 spec checkpoint in
the `_last_checkpoint` file, so that readers don't have to read the V2 Checkpoint.

E.g. showing the content of V2 spec checkpoint:
```
{"checkpointMetadata":{"version":364475,"tags":{}}}
{"metaData":{...}}
{"protocol":{...}}
{"txn":{"appId":"3ba13872-2d47-4e17-86a0-21afd2a22395","version":364475}}
{"txn":{"appId":"3ae45b72-24e1-865a-a211-34987ae02f2a","version":4389}}
{"sidecar":{"path":"3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet","sizeInBytes":2341330,"modificationTime":1512909768000,"tags":{}}
{"sidecar":{"path":"016ae953-37a9-438e-8683-9a9a4a79a395.parquet","sizeInBytes":8468120,"modificationTime":1512909848000,"tags":{}}
```

Another example of a v2 spec checkpoint without sidecars:
```
{"checkpointMetadata":{"version":364475,"tags":{}}}
{"metaData":{...}}
{"protocol":{...}}
{"txn":{"appId":"3ba13872-2d47-4e17-86a0-21afd2a22395","version":364475}}
{"add":{"path":"date=2017-12-10/part-000...c000.gz.parquet",...}
{"add":{"path":"date=2017-12-09/part-000...c000.gz.parquet",...}
{"remove":{"path":"date=2017-12-08/part-000...c000.gz.parquet",...}
```

#### V1 Spec

The V1 Spec does not support [sidecar files](#sidecar-files) and [checkpoint metadata](#checkpoint-metadata).
These are flat checkpoints which contains all actions mentioned [here](#checkpoints-1).

### Checkpoint Naming Scheme
Delta supports three checkpoint naming schemes: UUID-named, classic, and multi-part.

#### UUID-named checkpoint
This naming scheme represents a [V2 spec checkpoint](#v2-spec) with following file name: `n.checkpoint.u.{json/parquet}`,
where `u` is a UUID and `n` is the snapshot version that this checkpoint represents.
The UUID-named checkpoints may be in JSON or parquet format. Since these are following [V2 spec](#v2-spec), they must
have a [checkpoint metadata](#checkpoint-metadata) action and may reference zero or more checkpoint [sidecar files](#sidecar-files).

Example-1: Json UUID-named checkpoint with sidecars

```
00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json
_sidecars/016ae953-37a9-438e-8683-9a9a4a79a395.parquet
_sidecars/3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet
_sidecars/7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.parquet
```

Example-2: Parquet UUID-named checkpoint with sidecars

```
00000000000000000020.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet
_sidecars/016ae953-37a9-438e-8683-9a9a4a79a395.parquet
_sidecars/3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet
```

Example-3: Json UUID-named checkpoint without sidecars

```
00000000000000000112.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json
```

#### Classic checkpoint

A classic checkpoint for version `n` uses the file name `n.checkpoint.parquet`. For example:

```
00000000000000000010.checkpoint.parquet
```

If two checkpoint writers race to create the same classic checkpoint, the latest writer wins.
However, this should not matter because both checkpoints should contain the same information and a
reader could safely use either one.

A classic checkpoint could:
1. Either follow [V1 spec](#v1-spec) or
2. Could follow [V2 spec](#v2-spec). This is possible only when
[V2 Checkpoint table feature](#v2-checkpoint-table-feature) is enabled. In this case it must include
[checkpoint metadata](#checkpoint-metadata) and may or may not have [sidecar files](#sidecar-file-information).

#### Multi-part checkpoint
Multi-part checkpoint uses parquet format.
This checkpoint type is [deprecated](#problems-with-multi-part-checkpoints) and writers should avoid using it.

A multi-part checkpoint for version `n` consists of `p` "part" files (`p > 1`), where part `o` of `p` is named `n.checkpoint.o.p.parquet`. For example:

```
00000000000000000010.checkpoint.0000000001.0000000003.parquet
00000000000000000010.checkpoint.0000000002.0000000003.parquet
00000000000000000010.checkpoint.0000000003.0000000003.parquet
```

For [safety reasons](#problems-with-multi-part-checkpoints), multi-part checkpoints MUST be clustered by
spark-style hash partitioning. If the table supports [Deletion Vectors](#deletion-vectors), the partitioning
key is the logical file identifier `(path, dvId)`; otherwise the key is just `path` (not `(path, NULL)`). This
ensures deterministic content in each part file in case of multiple attempts to write the files -- even when
older and newer Delta clients race.

##### Problems with multi-part checkpoints

Because they cannot be written atomically, multi-part checkpoints have several weaknesses:

1. A writer cannot validate the content of the just-written checkpoint before readers could start using it.

2. Two writers who race to produce the same checkpoint (same version, same number of parts) can overwrite each other, producing an arbitrary mix of checkpoint part files. If an overwrite changes the content of a file in any way, the resulting checkpoint may not produce an accurate snapshot.

3. Not amenable to performance and scalability optimizations. For example, there is no way to store skipping stats for checkpoint parts, nor to reuse checkpoint part files across multiple checkpoints.

4. Multi-part checkpoints also bloat the _delta_log dir and slow down LIST operations.

The [UUID-named](#uuid-named-checkpoint) checkpoint (which follows [V2 spec](#v2-spec)) solves all
of these problems and should be preferred over multi-part checkpoints. For this reason, Multi-part
checkpoints are forbidden when [V2 Checkpoints table feature](#v2-checkpoint-table-feature) is enabled.

### Handling Backward compatibility while moving to UUID-named v2 Checkpoints

A UUID-named v2 Checkpoint should only be created by clients if the [v2 checkpoint table feature](#v2-checkpoint-table-feature) is enabled.
When UUID-named v2 checkpoints are enabled, Writers should occasionally create a v2 [Classic Checkpoint](#classic-checkpoint)
to maintain compatibility with older clients which do not support [v2 checkpoint table feature](#v2-checkpoint-table-feature) and
so do not recognize UUID-named checkpoints. These classic checkpoints have the same content as the UUID-named v2 checkpoint, but older
clients will recognize the classic file name, allowing them to extract [Protocol](#protocol-evolution) and fail gracefully with an
invalid protocol version error on v2-checkpoint-enabled tables. Writers should create classic checkpoints often enough to allow older
clients to discover them and fail gracefully.

### Allowed combinations for `checkpoint spec` <-> `checkpoint file naming`

Checkpoint Spec | [UUID-named](#uuid-named-checkpoint) | [classic](#classic-checkpoint) | [multi-part](#multi-part-checkpoint)
-|-|-|-
[V1](#v1-spec) | Invalid | Valid | Valid
[V2](#v2-spec) | Valid | Valid | Invalid

### Metadata Cleanup

The _delta_log directory grows over time as more and more commits and checkpoints are accumulated.
Implementations are recommended to delete expired commits and checkpoints in order to reduce the directory size.
The following steps could be used to do cleanup of the DeltaLog directory:
1. Identify a threshold (in days) uptil which we want to preserve the deltaLog. Let's refer to
midnight UTC of that day as `cutOffTimestamp`. The newest commit not newer than the `cutOffTimestamp` is
the `cutoffCommit`, because a commit exactly at midnight is an acceptable cutoff. We want to retain everything including and after the `cutoffCommit`.
2. Identify the newest checkpoint that is not newer than the `cutOffCommit`. A checkpoint at the `cutOffCommit` is ideal, but an older one will do. Let's call it `cutOffCheckpoint`.
We need to preserve the `cutOffCheckpoint` (both the checkpoint file and the JSON commit file at that version) and all published commits after it. The JSON commit file at the `cutOffCheckpoint` version must be preserved because checkpoints do not preserve [commit provenance information](#commit-provenance-information) (e.g., `commitInfo` actions), which may be required by table features such as [In-Commit Timestamps](#in-commit-timestamps). All published commits after `cutOffCheckpoint` must be preserved to enable time travel for commits between `cutOffCheckpoint` and the next available checkpoint.
    - If no `cutOffCheckpoint` can be found, do not proceed with metadata cleanup as there is
      nothing to cleanup.
3. Delete all [delta log entries](#delta-log-entries), [checkpoint files](#checkpoints), and
   [version checksum files](#version-checksum-file) before the `cutOffCheckpoint` checkpoint. Also delete all the [log compaction files](#log-compaction-files)
   having startVersion <= `cutOffCheckpoint`'s version.
    - Also delete all the [staged commit files](#staged-commit) having version <=
      `cutOffCheckpoint`'s version from the `_delta_log/_staged_commits` directory.
4. Now read all the available [checkpoints](#checkpoints-1) in the _delta_log directory and identify
the corresponding [sidecar files](#sidecar-files). These sidecar files need to be protected.
5. List all the files in `_delta_log/_sidecars` directory, preserve files that are less than a day
old (as of midnight UTC), to not break in-progress checkpoints. Also preserve the referenced sidecar files
identified in Step-4 above. Delete everything else.

## Data Files
 - Data files MUST be uniquely named and MUST NOT be overwritten. The reference implementation uses a GUID in the name to ensure this property.

## Append-only Tables
To support this feature:
 - The table must be on a Writer Version starting from 2 up to 7.
 - If the table is on Writer Version 7, the feature `appendOnly` must exist in the table `protocol`'s `writerFeatures`.

When supported, and if the table has a property `delta.appendOnly` set to `true`:
 - New log entries MUST NOT change or remove data from the table.
 - New log entries may rearrange data (i.e. `add` and `remove` actions where `dataChange=false`).

To remove the append-only restriction, the table property `delta.appendOnly` must be set to `false`, or it must be removed.

## Column Invariants
To support this feature
 - If the table is on a Writer Version starting from 2 up to 6, Column Invariants are always enabled.
 - If the table is on Writer Version 7, the feature `invariants` must exist in the table `protocol`'s `writerFeatures`.

When supported:
 - The `metadata` for a column in the table schema MAY contain the key `delta.invariants`.
 - The value of `delta.invariants` SHOULD be parsed as a JSON string containing a boolean SQL expression at the key `expression.expression` (that is, `{"expression": {"expression": "<SQL STRING>"}}`).
 - Writers MUST abort any transaction that adds a row to the table, where an invariant evaluates to `false` or `null`.

For example, given the schema string (pretty printed for readability. The entire schema string in the log should be a single JSON line):

```json
{
    "type": "struct",
    "fields": [
        {
            "name": "x",
            "type": "integer",
            "nullable": true,
            "metadata": {
                "delta.invariants": "{\"expression\": { \"expression\": \"x > 3\"} }"
            }
        }
    ]
}
```

Writers should reject any transaction that contains data where the expression `x > 3` returns `false` or `null`.

## CHECK Constraints

To support this feature:
- If the table is on a Writer Version starting from 3 up to 6, CHECK Constraints are always supported.
- If the table is on Writer Version 7, a feature name `checkConstraints` must exist in the table `protocol`'s `writerFeatures`.

CHECK constraints are stored in the map of the `configuration` field in [Metadata](#change-metadata). Each CHECK constraint has a name and is stored as a key value pair. The key format is `delta.constraints.{name}`, and the value is a SQL expression string whose return type must be `Boolean`. Columns referred by the SQL expression must exist in the table schema.

Rows in a table must satisfy CHECK constraints. In other words, evaluating the SQL expressions of CHECK constraints must return `true` for each row in a table.

For example, a key value pair (`delta.constraints.birthDateCheck`, `birthDate > '1900-01-01'`) means there is a CHECK constraint called `birthDateCheck` in the table and the value of the `birthDate` column in each row must be greater than `1900-01-01`.

Hence, a writer must follow the rules below:
- CHECK Constraints may not be added to a table unless the above "to support this feature" rules are satisfied. When adding a CHECK Constraint to a table for the first time, writers are allowed to submit a `protocol` change in the same commit to add support of this feature.
- When adding a CHECK constraint to a table, a writer must validate the existing data in the table and ensure every row satisfies the new CHECK constraint before committing the change. Otherwise, the write operation must fail and the table must stay unchanged.
- When writing to a table that contains CHECK constraints, every new row being written to the table must satisfy CHECK constraints in the table. Otherwise, the write operation must fail and the table must stay unchanged.

## Generated Columns

To support this feature:
 - If the table is on a Writer Version starting from 4 up to 6, Generated Columns are always supported.
 - If the table is on Writer Version 7, a feature name `generatedColumns` must exist in the table `protocol`'s `writerFeatures`.

When supported:
 - The `metadata` for a column in the table schema MAY contain the key `delta.generationExpression`.
 - The value of `delta.generationExpression` SHOULD be parsed as a SQL expression.
 - Writers MUST enforce that any data writing to the table satisfy the condition `(<value> <=> <generation expression>) IS TRUE`. `<=>` is the NULL-safe equal operator which performs an equality comparison like the `=` operator but returns `TRUE` rather than NULL if both operands are `NULL`

## Default Columns

Delta supports defining default expressions for columns on Delta tables. Delta will generate default values for columns when users do not explicitly provide values for them when writing to such tables, or when the user explicitly specifies the `DEFAULT` SQL keyword for any such column.

Semantics for write and read operations:
- Note that this metadata only applies for write operations, not read operations.
- Table write operations (such as SQL INSERT, UPDATE, and MERGE commands) will use the default values. For example, this SQL command will use default values: `INSERT INTO t VALUES (42, DEFAULT);`
- Table operations that add new columns (such as SQL ALTER TABLE ... ADD COLUMN commands) MUST not specify a default value for any column in the same command that the column is created. For example, this SQL command is not supported in Delta Lake: `ALTER TABLE t ADD COLUMN c INT DEFAULT 42;`
- Note that it is acceptable to assign or update default values for columns that were already created in previous commands, however. For example, this SQL command is valid: `ALTER TABLE t ALTER COLUMN c SET DEFAULT 42;`

Enablement:
- The table must be on Writer Version 7, and a feature name `allowColumnDefaults` must exist in the table `protocol`'s `writerFeatures`.

When enabled:
- The `metadata` for the column in the table schema MAY contain the key `CURRENT_DEFAULT`.
- The value of `CURRENT_DEFAULT` SHOULD be parsed as a SQL expression.
- Writers MUST enforce that before writing any rows to the table, for each such requested row that lacks any explicit value (including NULL) for columns with default values, the writing system will assign the result of evaluating the default value expression for each such column as the value for that column in the row. By the same token, if the engine specified the explicit `DEFAULT` SQL keyword for any column, the expression result must be substituted in the same way.
- All columns of `variant` type must default to null.

## Identity Columns

Delta supports defining Identity columns on Delta tables. Delta will generate unique values for Identity columns when users do not explicitly provide values for them when writing to such tables. To support Identity Columns:
 - The table must be on Writer Version 6, or
 - The table must be on Writer Version 7, and a feature name `identityColumns` must exist in the table `protocol`'s `writerFeatures`.

When supported, the `metadata` for a column in the table schema MAY contain the following keys for Identity Column properties:
- `delta.identity.start`: Starting value for the Identity column. This is a long type value. It should not be changed after table creation.
- `delta.identity.step`: Increment to the next Identity value. This is a long type value. It cannot be set to 0. It should not be changed after table creation.
- `delta.identity.highWaterMark`: The highest value generated for the Identity column. This is a long type value. When `delta.identity.step` is positive (negative), this should be the largest (smallest) value in the column.
- `delta.identity.allowExplicitInsert`: True if this column allows explicitly inserted values. This is a boolean type value. It should not be changed after table creation.

When `delta.identity.allowExplicitInsert` is true, writers should meet the following requirements:
- Users should be allowed to provide their own values for Identity columns.

When `delta.identity.allowExplicitInsert` is false, writers should meet the following requirements:
- Users should not be allowed to provide their own values for Identity columns.
- Delta should generate values that satisfy the following requirements
  - The new value does not already exist in the column.
  - The new value should satisfy `value = start + k * step` where k is a non-negative integer.
  - The new value should be higher than `delta.identity.highWaterMark`. When `delta.identity.step` is positive (negative), the new value should be the greater (smaller) than `delta.identity.highWaterMark`.
- Overflow when calculating generated Identity values should be detected and such writes should not be allowed.
- `delta.identity.highWaterMark` should be updated to the new highest value when the write operation commits.

## Materialize Partition Columns

When this feature is supported, partition columns are physically written to Parquet files alongside the data columns. To support this feature:
 - The table must be on Writer Version 7, and a feature name `materializePartitionColumns` must exist in the table `protocol`'s `writerFeatures`.

Unlike most writer features, `materializePartitionColumns` has no associated `delta.enable*` table property and defines no additional metadata requirements. It is therefore [active](#active-features) whenever it is [supported](#supported-features): its presence in the `protocol`'s `writerFeatures` alone forces the writer requirements below. Hence, for this feature, the terms *supported*, *enabled*, and *active* (including in the decision matrix below) all refer to the same state.

When supported:
 - When the writer feature `materializePartitionColumns` is set in the protocol, writers must materialize partition columns into every newly added Parquet data file referenced by an `AddFile` action. Each materialized partition column value must equal the corresponding logical partition value recorded in that file's `AddFile` `partitionValues`. This mimics the same partition column materialization requirement from [IcebergCompatV1](#iceberg-compatibility-v1) and [IcebergCompatV2](#iceberg-compatibility-v2). As such, the `materializePartitionColumns` feature can be seen as a subset of the requirements imposed by those features, providing the partition column materialization guarantee independently without requiring full Iceberg compatibility.
 - When the writer feature `materializePartitionColumns` is not set in the table protocol, writers are not required to write partition columns to data files. Note that other features might still require materialization of partition values, such as [IcebergCompatV1](#iceberg-compatibility-v1).

When [Column Mapping](#column-mapping) is enabled, materialized partition columns are written to the Parquet data file using their assigned physical column names and field IDs, the same as data columns.

This feature does not impose any requirements on readers. All Delta readers must be able to read the table regardless of whether partition columns are materialized in the data files. If partition values are present in both parquet and AddFile metadata, Delta readers should continue to read partition values from AddFile metadata. Also, [file-level statistics](#per-file-statistics) should not be written for the partition column as it would repeat information already present in an AddFile's `partitionValues`.

Note that this table feature, as well as [IcebergCompatV1](#iceberg-compatibility-v1) (and related table features that require partition column materialization), if enabled, take priority over the `delta.writePartitionColumnsToParquet` table property. In other words, if a table feature is enabled that requires materialization of partition columns, and table metadata contains a `false` value for `delta.writePartitionColumnsToParquet`, partition columns must be materialized.

| Table feature enablement | Value of `delta.writePartitionColumnsToParquet` table property | Writer requirement |
| ------------------------ | -------------------------------------------------------------- | ------------------ |
| A writer feature requiring partition column materialization (eg. `materializePartitionColumns`) is *enabled* | `false` | Partition columns *must* be materialized in parquet data files |
| A writer feature requiring partition column materialization (eg. `materializePartitionColumns`) is *enabled* | `true` | Partition columns *must* be materialized in parquet data files |
| A writer feature requiring partition column materialization (eg. `materializePartitionColumns`) is *enabled* | unset | Partition columns *must* be materialized in parquet data files |
| No writer feature requiring partition column materialization is enabled | `false` | Partition columns *should not* be materialized in parquet data files |
| No writer feature requiring partition column materialization is enabled | `true` | Partition columns *should* be materialized in parquet data files |
| No writer feature requiring partition column materialization is enabled | unset | No requirement on partition column materialization |

The value of having both the table feature `materializePartitionColumns` and the table property `delta.writePartitionColumnsToParquet` supported is that not every table is going to need the heightened requirement of only allowing writes from writers that understand `materializePartitionColumns`. In other words, `materializePartitionColumns` imposes a writer compatibility edge that `delta.writePartitionColumnsToParquet` does not.

## Writer Version Requirements

The requirements of the writers according to the protocol versions are summarized in the table below. Each row inherits the requirements from the preceding row.

<br> | Requirements
-|-
Writer Version 2 | - Respect [Append-only Tables](#append-only-tables)<br>- Respect [Column Invariants](#column-invariants)
Writer Version 3 | - Enforce `delta.checkpoint.writeStatsAsJson`<br>- Enforce `delta.checkpoint.writeStatsAsStruct`<br>- Respect [`CHECK` constraints](#check-constraints)
Writer Version 4 | - Respect [Change Data Feed](#add-cdc-file)<br>- Respect [Generated Columns](#generated-columns)
Writer Version 5 | Respect [Column Mapping](#column-mapping)
Writer Version 6 | Respect [Identity Columns](#identity-columns)
Writer Version 7 | Respect [Table Features](#table-features) for writers

# Requirements for Readers

This section documents additional requirements that readers must respect in order to produce correct scans of a Delta table.

## Reader Version Requirements

The requirements of the readers according to the protocol versions are summarized in the table below. Each row inherits the requirements from the preceding row.

<br> | Requirements
-|-
Reader Version 2 | Respect [Column Mapping](#column-mapping)
Reader Version 3 | Respect [Table Features](#table-features) for readers<br> - Writer Version must be 7

# Table Properties

Delta Lake tables support a set of properties stored in the `configuration` field of the `metaData` action that control various aspects of table behavior.

Property | Description | Details
-|-|-
`delta.parquet.compression.codec` | Compression codec writers SHOULD use for new Parquet data and checkpoint files. Changing this property does not affect existing files; a table may contain files written with different codecs, which is a normal and expected state. | Widely supported values (matched case-insensitively): `uncompressed`/`none` (no compression), `snappy`, `gzip`, `lz4` (deprecated, Hadoop framing), `lz4_raw` ([LZ4 block format](https://parquet.apache.org/docs/file-format/data-pages/compression/#lz4_raw)), `zstd`.<br><br>When absent, writers SHOULD default to `zstd`. If a writer does not support or recognize the specified codec, it SHOULD abort with an appropriate error or fall back to a default codec.<br><br>Readers SHOULD support all codecs listed above regardless of the current property value. Parquet files written with other [parquet-supported codecs](https://parquet.apache.org/docs/file-format/data-pages/compression/) may also exist; readers MAY support reading these files.
`delta.parquet.format.version` | Parquet data page format writers SHOULD use for new data and checkpoint files. This property is a directive to writers only; readers do not need to consult it, as Parquet pages are self-describing via the `PageType` field in each page header. Changing this property does not affect existing files; a table MAY contain files written with different data page versions, which is a normal and expected state. | Valid values: `1.0.0` (DataPageV1) and `2.x.x` (DataPageV2, where `x.x` is any minor.patch version). Recommended values are `1.0.0` and `2.12.0`.<br><br>When absent, writers SHOULD default to `1.0.0`. Writers SHOULD validate this property and abort if the value does not match `1.0.0` or `2.MINOR.PATCH`.<br><br>Readers SHOULD support both DataPageV1 and DataPageV2 pages regardless of this property's value. Tables intended for access by engines beyond the Delta Lake connectors SHOULD use `1.0.0`, as DataPageV2 support varies across the broader Parquet ecosystem.
`delta.enableVariantShredding` | When `true`, writers could write variant data to parquet files in [shredded](#variant-shredding) format. | Valid values: `true` (shredding allowed) and `false` (shredding not allowed).<br><br>When enabled, writers must ensure that the `variantShredding` table feature is present in the table `protocol`'s `readerFeatures` and `writerFeatures`.
`delta.writePartitionColumnsToParquet` | Controls whether writers SHOULD write partition columns in newly written data parquet files, in the absence of any writer features that necessitate writing of partition columns (eg. `IcebergCompatV1`). In other words, if no writer feature is enabled that requires materialization of partition columns, writers should read this property to decide whether to materialize partition columns in data parquet files or not. Writer features requirements take precedence over this property's value. Readers should continue to read partition values off of AddFile actions, regardless of the presence of partition values in data files. File-level statistics should not be present for partition columns in partitioned tables in any case. This setting does not apply to writers of files of any other file format. | Boolean field, with valid values `false` and `true`.

# Appendix

## Valid Feature Names in Table Features

Feature | Name | Readers or Writers?
-|-|-
[Append-only Tables](#append-only-tables) | `appendOnly` | Writers only
[Column Invariants](#column-invariants) | `invariants` | Writers only
[`CHECK` constraints](#check-constraints) | `checkConstraints` | Writers only
[Generated Columns](#generated-columns) | `generatedColumns` | Writers only
[Default Columns](#default-columns) | `allowColumnDefaults` | Writers only
[Change Data Feed](#add-cdc-file) | `changeDataFeed` | Writers only
[Column Mapping](#column-mapping) | `columnMapping` | Readers and writers
[Identity Columns](#identity-columns) | `identityColumns` | Writers only
[Deletion Vectors](#deletion-vectors) | `deletionVectors` | Readers and writers
[Row Tracking](#row-tracking) | `rowTracking` | Writers only
[Timestamp without Timezone](#timestamp-without-timezone-timestampNtz) | `timestampNtz` | Readers and writers
[Domain Metadata](#domain-metadata) | `domainMetadata` | Writers only
[V2 Checkpoint](#v2-checkpoint-table-feature) | `v2Checkpoint` | Readers and writers
[Catalog-managed Tables](#catalog-managed-tables) | `catalogManaged` | Readers and writers
[Iceberg Compatibility V1](#iceberg-compatibility-v1) | `icebergCompatV1` | Writers only
[Iceberg Compatibility V2](#iceberg-compatibility-v2) | `icebergCompatV2` | Writers only
[Clustered Table](#clustered-table) | `clustering` | Writers only
[VACUUM Protocol Check](#vacuum-protocol-check) | `vacuumProtocolCheck` | Readers and Writers
[In-Commit Timestamps](#in-commit-timestamps) | `inCommitTimestamp` | Writers only
[Materialize Partition Columns](#materialize-partition-columns) | `materializePartitionColumns` | Writers only

## Deletion Vector Format

Deletion Vectors are basically sets of row indexes, that is 64-bit integers that describe the position (index) of a row in a parquet file starting from zero. We store these sets in a compressed format. The fundamental building block for this is the open source [RoaringBitmap](https://roaringbitmap.org/) library. RoaringBitmap is a flexible format for storing 32-bit integers that automatically switches between three different encodings at the granularity of a 16-bit block (64K values):

- Simple integer array, when the number of values in the block is small.
- Bitmap-compressed, when the number of values in the block is large and scattered.
- Run-length encoded, when the number of values in the block is large, but clustered.

The serialization format is [standardized](https://github.com/RoaringBitmap/RoaringFormatSpec), and both [Java](https://github.com/lemire/RoaringBitmap/) and [C/C++](https://github.com/RoaringBitmap/CRoaring) implementations are available (among others).

The above description only applies to 32-bit bitmaps, but Deletion Vectors use 64-bit integers. In order to extend coverage from 32 to 64 bits, RoaringBitmaps defines a "portable" serialization format in the [RoaringBitmaps Specification](https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations). This format essentially splits the space into an outer part with the most significant 32-bit "keys" indexing the least significant 32-bit RoaringBitmaps in ascending sequence. The spec calls these least signficant 32-bit RoaringBitmaps "buckets".

Bytes | Name | Description
-|-|-
0 – 7 | numBuckets | The number of distinct 32-bit buckets in this bitmap.
`repeat for each bucket b` | | For each bucket in ascending order of keys.
`<start of b>` – `<start of b> + 3` | key | The most significant 32-bit of all the values in this bucket.
`<start of b> + 4` – `<end of b>` | bucketData | A serialized 32-bit RoaringBitmap with all the least signficant 32-bit entries in this bucket.

The 32-bit serialization format then consists of a header that describes all the (least signficant) 16-bit containers, their types (s. above), and their key (most significant 16-bits).
This is followed by the data for each individual container in a container-specific format.

Reference Implementations of the Roaring format:

- [32-bit Java RoaringBitmap](https://github.com/RoaringBitmap/RoaringBitmap/blob/c7993318d7224cd3cc0244dcc99c8bbc5ddb0c87/RoaringBitmap/src/main/java/org/roaringbitmap/RoaringArray.java#L905-L949)
- [64-bit Java RoaringNavigableBitmap](https://github.com/RoaringBitmap/RoaringBitmap/blob/c7993318d7224cd3cc0244dcc99c8bbc5ddb0c87/RoaringBitmap/src/main/java/org/roaringbitmap/longlong/Roaring64NavigableMap.java#L1253-L1260)

Delta uses the format described above as a black box, but with two additions:

1. We prepend a "magic number", which can be used to make sure we are reading the correct format and also retains the ability to evolve the format in the future.
2. We require that every "key" (s. above) in the bitmap has a 0 as its most significant bit. This ensures that in Java, where values are read signed, we never read negative keys. 

The concrete serialization format is as follows (all numerical values are written in little endian byte order):

Bytes | Name | Description
-|-|-
0 — 3 | magicNumber | 1681511377; Indicates that the following bytes are serialized in this exact format. Future alternative—but related—formats must have a different magic number, for example by incrementing this one.
4 — end | bitmap | A serialized 64-bit bitmap in the portable standard format as defined in the [RoaringBitmaps Specification](https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations). This can be treated as a black box by any Delta implementation that has a native, standard-compliant RoaringBitmap library available to pass these bytes to.

### Deletion Vector File Storage Format

Deletion Vectors can be stored in files in cloud storage or inline in the Delta log.
The format for storing DVs in file storage is one (or more) DV, using the 64-bit RoaringBitmaps described in the previous section, per file, together with a checksum for each DV.
The concrete format is as follows, with all numerical values written in big endian byte order:

Bytes | Name | Description
-|-|-
0 | version | The format version of this file: `1` for the format described here.
`repeat for each DV i` | | For each DV
`<start of i>` — `<start of i> + 3` | dataSize | Size of this DV’s data (without the checksum)
`<start of i> + 4` — `<start of i> + 4 + dataSize - 1` | bitmapData | One 64-bit RoaringBitmap serialised as described above.
`<start of i> + 4 + dataSize` — `<start of i> + 4 + dataSize + 3` | checksum | CRC-32 checksum of `bitmapData`

## Per-file Statistics
`add` and `remove` actions can optionally contain statistics about the data in the file being added or removed from the table.
These statistics can be used for eliminating files based on query predicates or as inputs to query optimization.

Global statistics record information about the entire file.
The following global statistic is currently supported:

Name | Description
-|-
numRecords | The number of records in this data file.
tightBounds | Whether per-column statistics are currently **tight** or **wide** (see below).

For any logical file where `deletionVector` is not `null`, the `numRecords` statistic *must* be present and accurate. That is, it must equal the number of records in the data file, not the valid records in the logical file.
In the presence of [Deletion Vectors](#Deletion-Vectors) the statistics may be somewhat outdated, i.e. not reflecting deleted rows yet. The flag `stats.tightBounds` indicates whether we have **tight bounds** (i.e. the min/maxValue exists[^1] in the valid state of the file) or **wide bounds** (i.e. the minValue is <= all valid values in the file, and the maxValue >= all valid values in the file). These upper/lower bounds are sufficient information for data skipping. Note, `stats.tightBounds` should be treated as `true` when it is not explicitly present in the statistics.

Per-column statistics record information for each column in the file and they are encoded, mirroring the schema of the actual data.
For example, given the following data schema:
```
|-- a: struct
|    |-- b: struct
|    |    |-- c: long
```

Statistics could be stored with the following schema:
```
|-- stats: struct
|    |-- numRecords: long
|    |-- tightBounds: boolean
|    |-- minValues: struct
|    |    |-- a: struct
|    |    |    |-- b: struct
|    |    |    |    |-- c: long
|    |-- maxValues: struct
|    |    |-- a: struct
|    |    |    |-- b: struct
|    |    |    |    |-- c: long
```

The following per-column statistics are currently supported:

Name | Description (`stats.tightBounds=true`) | Description (`stats.tightBounds=false`)
-|-|-
nullCount | The number of `null` values for this column | <p>If the `nullCount` for a column equals the physical number of records (`stats.numRecords`) then **all** valid rows for this column must have `null` values (the reverse is not necessarily true).</p><p>If the `nullCount` for a column equals 0 then **all** valid rows are non-`null` in this column (the reverse is not necessarily true).</p><p>If the `nullCount` for a column is any value other than these two special cases, the value carries no information and should be treated as if absent.</p>
minValues | A value that is equal to the smallest valid value[^1] present in the file for this column. If all valid rows are null, this carries no information. | A value that is less than or equal to all valid values[^1] present in this file for this column. If all valid rows are null, this carries no information.
maxValues | A value that is equal to the largest valid value[^1] present in the file for this column. If all valid rows are null, this carries no information. | A value that is greater than or equal to all valid values[^1] present in this file for this column. If all valid rows are null, this carries no information.

[^1]: String columns are cut off at a fixed prefix length. Timestamp columns are truncated down to milliseconds.

### Statistics for Variant Columns

- The `nullCount` stat for a Variant column is a LONG representing the nullcount for the Variant column itself (nullcount stats are not captured for individual paths within the Variant).
- The `minValues` and `maxValues` stats for a Variant column are Variant objects, where the object keys are [normalized JSON path expressions](https://www.rfc-editor.org/rfc/rfc9535.html#name-normalized-paths), and the object values are the primitive Variant values representing the lower and upper bound for that field.
- In JSON, the `minValues` and `maxValues` stats for a Variant column are [binary-encoded](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md) Variant values, concatenating the `metadata` and `value`, and serialized to strings using [z85](https://rfc.zeromq.org/spec/32/) encoding (see example below).
- In Parquet, the `minValues` and `maxValues` stats for a Variant column are Parquet Variant columns, following the Parquet Variant [encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md) and [shredding](https://github.com/apache/parquet-format/blob/master/VariantShredding.md) specifications.
- In Parquet, the Variant `minValues` and `maxValues` stats are allowed to be shredded, but it is not required.
- Each path in the Variant `minValues` (`maxValues`) value is the independently computed min (max) stat for the corresponding path in the file's Variant data, so e.g. `minValues.v:a` and `minValues.v:b` could come from different rows in the file.
- Min/max stats may only be written for primitive (leaf) values, packed into a Variant representation.
- Min/max stats may only be written for a path if that path has the same data type in every row of the data file.
- If a path is present in both minValues and maxValues for a given file, the Variant type for that path must be the same in both.
- A path may be present in minValues but not maxValues (or vice versa) for a given file. The paths and types can vary from file to file.
- Subject to the above constraints, the writer of a given file determines which Variant leaf paths (if any) to emit statistics for.

For a table with a single Variant column (`varCol: variant`) in its data schema, example statistics in JSON would look like:

```
"stats": {
  "nullCount": {
    "varCol": 2
  }
  "minValues": {
    "varCol": "0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu"
  },
  "maxValues": {
    "varCol": "0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K"
  }
}
```
The corresponding human-readable form is:
```
"stats": {
  "nullCount": {
    "varCol": 2
  }
  "minValues": {
    "varCol": {
      "$['a']" : "min-string",
      "$['b']['c']" : 1
    }
  },
  "maxValues": {
    "varCol": {
      "$['a']" : "variant",
      "$['b']['c']" : 100
    }
  }
}
```

## Partition Value Serialization

Partition values are stored as strings, using the following formats. An empty string for any type translates to a `null` partition value.

Type | Serialization Format
-|-
string | No translation required
numeric types | The string representation of the number
date | Encoded as `{year}-{month}-{day}`. For example, `1970-01-01`
timestamp | Encoded as `{year}-{month}-{day} {hour}:{minute}:{second}` or `{year}-{month}-{day} {hour}:{minute}:{second}.{microsecond}`. For example: `1970-01-01 00:00:00`, or `1970-01-01 00:00:00.123456`. Timestamps may also be encoded as an ISO8601 formatted timestamp adjusted to UTC timestamp such as `1970-01-01T00:00:00.123456Z`
timestamp_ntz (timestamp without timezone) | Encoded as `{year}-{month}-{day} {hour}:{minute}:{second}` or `{year}-{month}-{day} {hour}:{minute}:{second}.{microsecond}` For example: `1970-01-01 00:00:00`, or `1970-01-01 00:00:00.123456` To use this type, a table must support a feature `timestampNtz`. See section [Timestamp without timezone (TimestampNtz)](#timestamp-without-timezone-timestampNtz) for more information.
boolean | Encoded as the string "true" or "false"
binary | Encoded as a string of escaped binary values. For example, `"\u0001\u0002\u0003"`

Note: A timestamp value in a partition value may be stored in one of the following ways:
1. Without a timezone, where the timestamp should be interpreted using the time zone of the system which wrote to the table.
2. Adjusted to UTC and stored in ISO8601 format.

It is highly recommended that modern writers adjust the timestamp to UTC and store the timestamp in ISO8601 format as outlined in 2.

## Schema Serialization Format

Delta uses a subset of Spark SQL's JSON Schema representation to record the schema of a table in the transaction log.
All column names must be unique regardless of casing.
A reference implementation can be found in [the catalyst package of the Apache Spark repository](https://github.com/apache/spark/tree/master/sql/catalyst/src/main/scala/org/apache/spark/sql/types).

### Primitive Types

Type Name | Description
-|-
string| UTF-8 encoded string of characters. See [Character Type Declarations](#character-type-declarations) for the representation of `CHAR(n)` and `VARCHAR(n)`.
long| 8-byte signed integer. Range: -9223372036854775808 to 9223372036854775807
integer|4-byte signed integer. Range: -2147483648 to 2147483647
short| 2-byte signed integer numbers. Range: -32768 to 32767
byte| 1-byte signed integer number. Range: -128 to 127
float| 4-byte single-precision floating-point numbers
double| 8-byte double-precision floating-point numbers
decimal| signed decimal number with fixed precision (maximum number of digits) and scale (number of digits on right side of dot). The precision and scale can be up to 38.
boolean| `true` or `false`
binary| A sequence of binary data.
date| A calendar date, represented as a year-month-day triple without a timezone.
timestamp| Microsecond precision timestamp elapsed since the Unix epoch, 1970-01-01 00:00:00 UTC. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `true`.
timestamp_ntz | Microsecond precision timestamp without a time zone (also called timestamp without time zone), elapsed since the Unix epoch, 1970-01-01 00:00:00, in a local timeline. It doesn't have the timezone information, and a value of this type can map to multiple physical time instants. It should always be displayed in the same way, regardless of the local time zone in effect. When this is stored in a parquet file, its `isAdjustedToUTC` must be set to `false`. To use this type, a table must support a feature `timestampNtz`. See section [Timestamp without timezone (TimestampNtz)](#timestamp-without-timezone-timestampNtz) for more information.
void| A column that contains only `null` values and is never materialized in data files. See section [Void Type](#void-type) for more information.

See Parquet [timestamp type](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#timestamp) for more details about timestamp and `isAdjustedToUTC`.

#### Character Type Declarations

_This section documents an existing metadata convention. It does not introduce new primitive types, table features, or reader and writer requirements._

SQL `CHAR(n)` and `VARCHAR(n)` declarations are represented by the Delta primitive type `string`, not by `char(n)` or `varchar(n)` in the schema's `type` field.
The original declaration can be retained as a string under the key `__CHAR_VARCHAR_TYPE_STRING` in a [top-level struct field's metadata](#struct-field).
The annotation is interpreted on that top-level field and describes its complete type, including any nested structs, arrays, and maps.
Replacing its `CHAR` and `VARCHAR` declarations with `string` gives the serialized field's type structure, including nested field names and order; nullability and other field metadata are specified separately by the serialized schema.
Preserving character semantics after a schema change depends on keeping the annotation consistent with the updated type structure.
A stale annotation can cause reads to fail, omit fields, or associate values with the wrong fields.
In affected implementations, write-time validation can apply length checks to the wrong field or lose existing checks, and subsequent metadata updates can persist a schema that drops newly added nested fields.
Removing the annotation instead removes the length checks and padding supplied by it; this does not preserve the character semantics of the affected fields.

In these declarations, `n` is a non-negative integer specifying the maximum number of Unicode code points in a non-null input string, including leading and trailing spaces.
It is not a count of UTF-8 bytes, UTF-16 code units, or grapheme clusters, and counting does not perform Unicode normalization.
For example, U+00E9 is one code point, whereas U+0065 followed by U+0301 is two; a supplementary character such as U+1F600 is one code point.
A zero-length declaration admits only the empty string or `null` when the length bound is enforced, subject to the field's nullability.
The range of declaration lengths accepted by a connector and its resource limits are implementation-specific.

With length validation enabled, the write path using this convention rejects values longer than `n`, including excess trailing spaces, rather than truncating or trimming them.
In the read-padded `CHAR(n)` representation, values shorter than `n` are right-padded with U+0020 SPACE on read; padding is not required as a write-time transformation.
`VARCHAR(n)` does not add padding, and `null` is not padded.
Consequently, a `CHAR(3)` value can be stored as `"a"` and returned as `"a  "` by a character-aware reader.
Already-padded values, including values produced by an upstream read or expression, can also be stored.
Neither declaration changes the [Parquet mapping for `string`](#delta-data-type-to-parquet-type-mappings) or implies a fixed-width physical encoding.
The existing [partition value serialization](#partition-value-serialization) also applies: an empty string in a partition value is interpreted as `null`.

The annotation uses the producing connector's SQL type-declaration syntax, including its identifier quoting and case rules.
This section does not define a portable grammar for the annotation.
For example, the following schema retains two top-level declarations and a declaration for array elements:

```json
{
  "type": "struct",
  "fields": [
    {
      "name": "fixed",
      "type": "string",
      "nullable": true,
      "metadata": {
        "__CHAR_VARCHAR_TYPE_STRING": "char(3)"
      }
    },
    {
      "name": "variable",
      "type": "string",
      "nullable": true,
      "metadata": {
        "__CHAR_VARCHAR_TYPE_STRING": "varchar(3)"
      }
    },
    {
      "name": "labels",
      "type": {
        "type": "array",
        "elementType": "string",
        "containsNull": true
      },
      "nullable": true,
      "metadata": {
        "__CHAR_VARCHAR_TYPE_STRING": "array<varchar(2)>"
      }
    }
  ]
}
```

This annotation is not an explicitly declared [CHECK constraint](#check-constraints) or [column invariant](#column-invariants).
Its presence does not provide a protocol-level guarantee that every writer enforces the length bound or every reader applies padding.
Clients that do not recognize its syntax can use the serialized field type without interpreting the annotation, exposing character fields as ordinary strings.
Data written without length validation can exceed the declared bound.
Missing metadata does not imply a length bound.
Comparison, collation, cast semantics, and handling of malformed declarations remain connector-specific.
The annotation belongs to the schema of each table version; changing a declaration does not imply that existing data files are rewritten.
See the [character type documentation](https://docs.delta.io/delta-batch/#char-and-varchar-columns) for connector behavior, configuration, and supported schema changes.

#### Void Type

_Note: `void` was never deliberately designed as a Delta feature; the Spark connector has produced such columns for a long time without it being specified here. This section documents that pre-existing behavior post-facto, rather than introducing it through the usual RFC process. Because such columns already exist in tables written by earlier clients, `void` is not gated by any table feature and applies to all tables._

`void` is a primitive type and can appear both as a top-level column and nested inside complex types.

On write, writers MUST omit `void` columns from data files; they do not appear in the data file's schema. On read, readers MUST reconstruct them as all-`null` columns, consistent with the [rule](#consistency-between-table-metadata-and-data-files) that columns present in the table schema but missing from a data file are read as `null`.

Because `void` is never written to data files, writers MUST reject operations that **would write new data files** when the table's schema contains any of the following shapes:
- a `void` type inside an `array` or `map` at any nesting level;
- a `struct` (at any nesting level) whose fields are all `void`; or
- a table whose columns are all `void`.

These restrictions are stated in terms of the **table schema**, not the schema of any individual data file. A table with such a schema can still be created, altered through metadata-only operations, and read. In particular, a table covered by these restrictions can be made writable by evolving its schema - for example, by changing a `void` column to another type.

A `void` column may be changed to any other data type through supported schema-evolution operations; this does not require the [Type Widening](#type-widening) table feature.

### Struct Type

A struct is used to represent both the top-level schema of the table as well as struct columns that contain nested columns. A struct is encoded as a JSON object with the following fields:

Field Name | Description
-|-
type | Always the string "struct"
fields | An array of fields

### Struct Field

A struct field represents a top-level or nested column.

Field Name | Description
-|-
name| Name of this (possibly nested) column
type| String containing the name of a primitive type, a struct definition, an array definition or a map definition
nullable| Boolean denoting whether this field can be null
metadata| A JSON map containing information about this column. Keys prefixed with `Delta` are reserved for the implementation. See [Column Metadata](#column-metadata) for more information on column level metadata that clients must handle when writing to a table.

### Array Type

An array stores a variable length collection of items of some type.

Field Name | Description
-|-
type| Always the string "array"
elementType| The type of element stored in this array, represented as a string containing the name of a primitive type, a struct definition, an array definition or a map definition
containsNull| Boolean denoting whether this array can contain one or more null values

### Map Type

A map stores an arbitrary length collection of key-value pairs with a single `keyType` and a single `valueType`.

Field Name | Description
-|-
type| Always the string "map".
keyType| The type of element used for the key of this map, represented as a string containing the name of a primitive type, a struct definition, an array definition or a map definition
valueType| The type of element used for the key of this map, represented as a string containing the name of a primitive type, a struct definition, an array definition or a map definition

### Variant Type

Variant data uses the Delta type name `variant` for Delta schema serialization.

Field Name | Description
-|-
type | Always the string "variant"

### Column Metadata
A column metadata stores various information about the column.
For example, this MAY contain some keys like [`delta.columnMapping`](#column-mapping) or [`delta.generationExpression`](#generated-columns) or [`CURRENT_DEFAULT`](#default-columns).  
Field Name | Description
-|-
delta.columnMapping.*| These keys are used to store information about the mapping between the logical column name to  the physical name. See [Column Mapping](#column-mapping) for details.
delta.identity.*| These keys are for defining identity columns. See [Identity Columns](#identity-columns) for details.
delta.invariants| JSON string contains SQL expression information. See [Column Invariants](#column-invariants) for details.
delta.generationExpression| SQL expression string. See [Generated Columns](#generated-columns) for details.
delta.typeChanges| JSON string containing information about previous type changes applied to this column. See [Type Change Metadata](#type-change-metadata) for details.

### Example

Example Table Schema:
```
|-- a: integer (nullable = false)
|-- b: struct (nullable = true)
|    |-- d: integer (nullable = false)
|-- c: array (nullable = true)
|    |-- element: integer (containsNull = false)
|-- e: array (nullable = true)
|    |-- element: struct (containsNull = true)
|    |    |-- d: integer (nullable = false)
|-- f: map (nullable = true)
|    |-- key: string
|    |-- value: string (valueContainsNull = true)
```

JSON Encoded Table Schema:
```
{
  "type" : "struct",
  "fields" : [ {
    "name" : "a",
    "type" : "integer",
    "nullable" : false,
    "metadata" : { }
  }, {
    "name" : "b",
    "type" : {
      "type" : "struct",
      "fields" : [ {
        "name" : "d",
        "type" : "integer",
        "nullable" : false,
        "metadata" : { }
      } ]
    },
    "nullable" : true,
    "metadata" : { }
  }, {
    "name" : "c",
    "type" : {
      "type" : "array",
      "elementType" : "integer",
      "containsNull" : false
    },
    "nullable" : true,
    "metadata" : { }
  }, {
    "name" : "e",
    "type" : {
      "type" : "array",
      "elementType" : {
        "type" : "struct",
        "fields" : [ {
          "name" : "d",
          "type" : "integer",
          "nullable" : false,
          "metadata" : { }
        } ]
      },
      "containsNull" : true
    },
    "nullable" : true,
    "metadata" : { }
  }, {
    "name" : "f",
    "type" : {
      "type" : "map",
      "keyType" : "string",
      "valueType" : "string",
      "valueContainsNull" : true
    },
    "nullable" : true,
    "metadata" : { }
  } ]
}
```

## Checkpoint Schema
The following examples uses a table with two partition columns: "date" and "region" of types date and string, respectively, and three data columns: "asset", "quantity", and "is_available" with data types string, double, and boolean. The checkpoint schema will look as follows:

```
|-- metaData: struct
|    |-- id: string
|    |-- name: string
|    |-- description: string
|    |-- format: struct
|    |    |-- provider: string
|    |    |-- options: map<string,string>
|    |-- schemaString: string
|    |-- partitionColumns: array<string>
|    |-- createdTime: long
|    |-- configuration: map<string, string>
|-- protocol: struct
|    |-- minReaderVersion: int
|    |-- minWriterVersion: int
|    |-- readerFeatures: array[string]
|    |-- writerFeatures: array[string]
|-- txn: struct
|    |-- appId: string
|    |-- version: long
|-- add: struct
|    |-- path: string
|    |-- partitionValues: map<string,string>
|    |-- size: long
|    |-- modificationTime: long
|    |-- dataChange: boolean
|    |-- stats: string
|    |-- tags: map<string,string>
|    |-- baseRowId: long
|    |-- defaultRowCommitVersion: long
|    |-- partitionValues_parsed: struct
|    |    |-- date: date
|    |    |-- region: string
|    |-- stats_parsed: struct
|    |    |-- numRecords: long
|    |    |-- minValues: struct
|    |    |    |-- asset: string
|    |    |    |-- quantity: double
|    |    |-- maxValues: struct
|    |    |    |-- asset: string
|    |    |    |-- quantity: double
|    |    |-- nullCount: struct
|    |    |    |-- asset: long
|    |    |    |-- quantity: long
|-- remove: struct
|    |-- path: string
|    |-- deletionTimestamp: long
|    |-- dataChange: boolean
|-- checkpointMetadata: struct
|    |-- version: long
|    |-- tags: map<string,string>
|-- sidecar: struct
|    |-- path: string
|    |-- sizeInBytes: long
|    |-- modificationTime: long
|    |-- tags: map<string,string>
```

Observe that `readerFeatures` and `writerFeatures` fields should comply with:
- If a table has Reader Version 3, then a writer must write checkpoints with a not-null `readerFeatures` in the schema.
- If a table has Writer Version 7, then a writer must write checkpoints with a not-null `writerFeatures` in the schema.
- If a table has neither of the above, then a writer chooses whether to write `readerFeatures` and/or `writerFeatures` into the checkpoint schema. But if it does, their values must be null.

Note that `remove` actions in the checkpoint are tombstones used only by VACUUM, and do not contain the `stats` and `tags` fields.

For a table that uses column mapping, whether in `id` or `name` mode, the schema of the `add` column will look as follows.

Schema definition:
```
{
  "type" : "struct",
  "fields" : [ {
    "name" : "asset",
    "type" : "string",
    "nullable" : true,
    "metadata" : {
      "delta.columnMapping.id": 1,
      "delta.columnMapping.physicalName": "col-b96921f0-2329-4cb3-8d79-184b2bdab23b"
    }
  }, {
    "name" : "quantity",
    "type" : "double",
    "nullable" : true,
    "metadata" : {
      "delta.columnMapping.id": 2,
      "delta.columnMapping.physicalName": "col-04ee4877-ee53-4cb9-b1fb-1a4eb74b508c"
    }
  }, {
    "name" : "date",
    "type" : "date",
    "nullable" : true,
    "metadata" : {
      "delta.columnMapping.id": 3,
      "delta.columnMapping.physicalName": "col-798f4abc-c63f-444c-9a04-e2cf1ecba115"
    }
  }, {
    "name" : "region",
    "type" : "string",
    "nullable" : true,
    "metadata" : {
      "delta.columnMapping.id": 4,
      "delta.columnMapping.physicalName": "col-19034dc3-8e3d-4156-82fc-8e05533c088e"
    }
  } ]
}
```

Checkpoint schema (just the `add` column):
```
|-- add: struct
|    |-- path: string
|    |-- partitionValues: map<string,string>
|    |-- size: long
|    |-- modificationTime: long
|    |-- dataChange: boolean
|    |-- stats: string
|    |-- tags: map<string,string>
|    |-- baseRowId: long
|    |-- defaultRowCommitVersion: long
|    |-- partitionValues_parsed: struct
|    |    |-- col-798f4abc-c63f-444c-9a04-e2cf1ecba115: date
|    |    |-- col-19034dc3-8e3d-4156-82fc-8e05533c088e: string
|    |-- stats_parsed: struct
|    |    |-- numRecords: long
|    |    |-- minValues: struct
|    |    |    |-- col-b96921f0-2329-4cb3-8d79-184b2bdab23b: string
|    |    |    |-- col-04ee4877-ee53-4cb9-b1fb-1a4eb74b508c: double
|    |    |-- maxValues: struct
|    |    |    |-- col-b96921f0-2329-4cb3-8d79-184b2bdab23b: string
|    |    |    |-- col-04ee4877-ee53-4cb9-b1fb-1a4eb74b508c: double
|    |    |-- nullCount: struct
|    |    |    |-- col-b96921f0-2329-4cb3-8d79-184b2bdab23b: long
|    |    |    |-- col-04ee4877-ee53-4cb9-b1fb-1a4eb74b508c: long
```

## Last Checkpoint File Schema

This last checkpoint file is encoded as JSON and contains the following information:

Field | Description
-|-
version | The version of the table when the last checkpoint was made.
size | The number of actions that are stored in the checkpoint.
parts | The number of fragments if the last checkpoint was written in multiple parts. This field is optional.
sizeInBytes | The number of bytes of the checkpoint. This field is optional.
numOfAddFiles | The number of AddFile actions in the checkpoint. This field is optional.
checkpointSchema | The schema of the checkpoint file. This field is optional.
tags | String-string map containing any additional metadata about the last checkpoint. This field is optional.
checksum | The checksum of the last checkpoint JSON. This field is optional.

The checksum field is an optional field which contains the MD5 checksum for fields of the last checkpoint json file.
Last checkpoint file readers are encouraged to validate the checksum, if present, and writers are encouraged to write the checksum
while overwriting the file. Refer to [this section](#json-checksum) for rules around calculating the checksum field
for the last checkpoint JSON.

### JSON checksum
To generate the checksum for the last checkpoint JSON, firstly, the checksum JSON is canonicalized and converted to a string. Then
the 32 character MD5 digest is calculated on the resultant string to get the checksum. Rules for [JSON](https://datatracker.ietf.org/doc/html/rfc8259) canonicalization are:

1. Literal values (`true`, `false`, and `null`) are their own canonical form
2. Numeric values (e.g. `42` or `3.14`) are their own canonical form
3. String values (e.g. `"hello world"`) are canonicalized by preserving the surrounding quotes and [URL-encoding](#how-to-url-encode-keys-and-string-values)
their content, e.g. `"hello%20world"`
4. Object values (e.g. `{"a": 10, "b": {"y": null, "x": "https://delta.io"} }` are canonicalized by:
   * Canonicalize each scalar (leaf) value following the rule for its type (literal, numeric, string)
   * Canonicalize each (string) name along the path to that value
   * Connect path segments by `+`, e.g. `"b"+"y"`
   * Connect path and value pairs by `=`, e.g. `"b"+"y"=null`
   * Sort canonicalized path/value pairs using a byte-order sort on paths. The byte-order sort can be done by converting paths to byte array using UTF-8 charset\
    and then comparing them, e.g. `"a" < "b"+"x" < "b"+"y"`
   * Separate ordered pairs by `,`, e.g. `"a"=10,"b"+"x"="https%3A%2F%2Fdelta.io","b"+"y"=null`

5. Array values (e.g. `[null, "hi ho", 2.71]`) are canonicalized as if they were objects, except the "name" has numeric type instead of string type, and gives the (0-based)
position of the corresponding array element, e.g. `0=null,1="hi%20ho",2=2.71`

6. Top level `checksum` key is ignored in the canonicalization process. e.g.
`{"k1": "v1", "checksum": "<anything>", "k3": 23}` is canonicalized to `"k1"="v1","k3"=23`

7. Duplicate keys are not allowed in the last checkpoint JSON and such JSON is considered invalid.

Given the following test sample JSON, a correct implementation of JSON canonicalization should produce the corresponding canonicalized form and checksum value:
e.g.
Json: `{"k0":"'v 0'", "checksum": "adsaskfljadfkjadfkj", "k1":{"k2": 2, "k3": ["v3", [1, 2], {"k4": "v4", "k5": ["v5", "v6", "v7"]}]}}`\
Canonicalized form: `"k0"="%27v%200%27","k1"+"k2"=2,"k1"+"k3"+0="v3","k1"+"k3"+1+0=1,"k1"+"k3"+1+1=2,"k1"+"k3"+2+"k4"="v4","k1"+"k3"+2+"k5"+0="v5","k1"+"k3"+2+"k5"+1="v6","k1"+"k3"+2+"k5"+2="v7"`\
Checksum is `6a92d155a59bf2eecbd4b4ec7fd1f875`

#### How to URL encode keys and string values
The [URL Encoding](https://datatracker.ietf.org/doc/html/rfc3986) spec is a bit flexible to give a reliable encoding. e.g. the spec allows both
uppercase and lowercase as part of percent-encoding. Thus, we require a stricter set of rules for encoding:

1. The string to be encoded must be represented as octets according to the UTF-8 character encoding
2. All octets except a-z / A-Z / 0-9 / "-" / "." / "_" / "~" are reserved
3. Always [percent-encode](https://datatracker.ietf.org/doc/html/rfc3986#section-2) reserved octets
4. Never percent-encode non-reserved octets
5. A percent-encoded octet consists of three characters: `%` followed by its 2-digit hexadecimal value in uppercase letters, e.g. `>` encodes to `%3E`

## Delta Data Type to Parquet Type Mappings
Below table captures how each Delta data type is stored physically in Parquet files. Parquet files are used for storing the table data or metadata ([checkpoints](#checkpoints)). Parquet has a limited number of [physical types](https://parquet.apache.org/docs/file-format/types/). Parquet [logical types](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md) are used to extend the types by specifying how the physical types should be interpreted.

For some of the Delta data types, there are multiple ways store the values physically in Parquet file. For example, `timestamp` can be stored either as `int96` or `int64`. The exact physical type depends on the engine that is writing the Parquet file and/or engine specific configuration options. For a Delta lake table reader, it is recommended that the Parquet file reader support at least the Parquet physical and logical types mentioned in the below table.

Delta Type Name | Parquet Physical Type | Parquet Logical Type
-|-|-
boolean| `boolean` |
byte| `int32` | `INT(bitwidth = 8, signed = true)`
short| `int32` | `INT(bitwidth = 16, signed = true)`
int| `int32` | `INT(bitwidth = 32, signed = true)`
long| `int64` | `INT(bitwidth = 64, signed = true)`
date| `int32` | `DATE`
timestamp| `int96` or `int64` | `TIMESTAMP(isAdjustedToUTC = true, units = microseconds)`
timestamp without time zone| `int96` or `int64` | `TIMESTAMP(isAdjustedToUTC = false, units = microseconds)`
float| `float` |
double| `double` |
decimal| `int32`, `int64` or `fixed_length_binary` | `DECIMAL(scale, precision)`
string| `binary` | `string (UTF-8)`
binary| `binary` |
array| either as `2-level` or `3-level` representation. Refer to [Parquet documentation](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists) for further details | `LIST`
map| either as `2-level` or `3-level` representation. Refer to [Parquet documentation](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps) for further details | `MAP`
struct| `group` |

Note that `void` columns are not stored in Parquet files. See section [Void Type](#void-type).

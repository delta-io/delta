# Expression Statistics
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/8247**

This protocol change adds the writer table feature `expressionStats-dev`. It lets a table keep
per-file minimum, maximum and null-count statistics for expressions, such as `upper(name)`, without
storing their values as columns, so readers can skip files for predicates over an expression, as
they do with per-column statistics.

The change has three parts:

- a registry in the `delta.expressionStats` metadata domain, listing the expressions the table keeps
  statistics for, each under a registration ID, a field ID taken from
  `delta.columnMapping.maxColumnId` as a new column's ID is;
- per-file entries in the file statistics, keyed by registration ID;
- reader and writer requirements for these entries, including where a table that supports
  `adaptiveMetadata` keeps them.

The protocol defines no function, because the same function can compute different results in
different engines. Even `upper` has inputs that a query doesn't show: the Unicode version its
library follows and, in some engines, a configuration setting that chooses the library. Newer
Unicode versions give some letters an uppercase form they lacked, so two engines, or one engine
before and after an upgrade, can return different results for the same string. A registration makes
every such input explicit. Its function name identifies exactly one behavior: what the function
computes for every value of its arguments. The function name fixes any input that selects among
behaviors, such as the Unicode version or a session's time zone. Only where the function's
definition declares such an input as a parameter is it a literal argument instead. A function that
Iceberg's specifications define, such as `truncate`, is named by its Iceberg function reference. Any
other function is named in a catalog in which only its owner defines names, as Iceberg's expressions
spec lets engines document a catalog name for their built-in functions. A reader uses an entry only
if it evaluates the predicate's function with the behavior that the entry's registration identifies.
Every entry must describe that behavior's results. As long as implementations name behaviors by that
rule, implementations that compute a function differently never use each other's entries.

## Motivation

Per-column statistics bound a column's values, not an expression's values over it, so filters on
expressions can't use them for data skipping. Take the predicate `upper(name) = 'ZOE'` and a file
whose `name` values are `active` and `Inactive`. In binary order, the bounds of `name` are
`Inactive` and `active`, and a value such as `Zoe`, whose upper case is `ZOE`, sorts between them,
so they cannot rule the file out. The bounds of `upper(name)` are `ACTIVE` and `INACTIVE`. Since
`ZOE` is above the maximum, a reader with these bounds could skip the file. Typical expressions in
such filters compute case-insensitive keys, numbers or dates parsed from strings, and geospatial
cell IDs.

Today such expressions get statistics in two ways, and neither is enough. A generated column changes
the schema, stores the expression's result in every row, and keeps the expression as a SQL string in
a dialect that the protocol does not specify. Statistics that one engine keeps privately are not
durable, because other writers can drop them when they re-add a file, and other engines can't use
them. This RFC makes statistics for expressions part of the protocol, so that writers that can't
compute them still keep them when they re-add a file unchanged or write a checkpoint that keeps file
statistics. Every reader that computes an expression with the behavior its registration identifies
can use them, under the conditions of [Reader
Requirements](#reader-requirements-for-expression-statistics).

## Feature summary

- Table feature name: `expressionStats-dev`. The `-dev` suffix, which `protocol_rfcs/README.md`
  recommends, marks the feature as experimental until the RFC is accepted; it is then dropped. The
  suffix matters because the format may still change.
- Readers and writers, or writers only: writers only. A reader that ignores the domain and the
  entries returns the same results. The feature adds no action type, data file or column, and
  "Clients must ignore such unrecognized fields" ([Protocol Evolution][protocol-evolution]). The
  reader requirements bind only readers that choose to use entries, so the domain imposes no
  requirement on readers ([Domain Metadata][domain-metadata]), as the reader requirements of [Row
  Tracking][row-tracking] apply only when row IDs or row commit versions are requested. The writer
  feature keeps entries durable. On a re-add, statistics from the latest version should replace
  earlier ones ([Add File and Remove File][add-file-and-remove-file]), so a writer that doesn't
  implement the feature could drop entries that other writers collected.
- Minimum protocol versions: writer version 7, and the reader version that `columnMapping` needs.
- Required features: `domainMetadata`, and `columnMapping` in mode `id` or `name`. Registration IDs
  are field IDs from `delta.columnMapping.maxColumnId`, and column arguments are ID references. As
  with other features that depend on column mapping, such as [Iceberg Compatibility
  V1][iceberg-compat-v1], a table without column mapping in mode `id` or `name` can't support this
  feature. The feature itself locks out no reader, but a table that enables column mapping to use it
  locks out readers that don't support column mapping.
- Features it can't be used with: `icebergWriterCompatV1`, `icebergWriterCompatV3` and the proposed
  `icebergNativeV4` ([delta-io/delta#7374][iceberg-native-v4]), whose allowlists don't include this
  feature.
- Features with rules of their own: `adaptiveMetadata`. On a table that supports both, the entries
  of files in its metadata tree are kept in `content_stats`, in the stats structs for their
  registrations' IDs (see Expression Statistics with Adaptive Metadata).
- Supported vs enabled: there is no table property. When the feature is supported, it is active.
- Table properties: none.

## Compatibility

| Case | Outcome |
|-|-|
| Old reader, table with this feature | Works correctly for a reader that supports the rest of the table's protocol, including `columnMapping`, because it ignores the domain and the entries. Typed checkpoint fields use only result types that the table's protocol allows, so a reader without, for example, `timestampNtz` already fails cleanly at the protocol check. |
| Old writer, table with this feature | Fails cleanly: the writer feature check rejects it. |
| New reader, table without this feature | Works correctly. Readers use entries only on tables that support the feature. |
| New writer, table without this feature | Works correctly. It may add the feature in any commit after which the table has column mapping in mode `id` or `name`, unless the table uses a feature listed in the Feature summary as one it can't be used with. |
| Existing table that enables the feature (mix of old and new files) | Works correctly. Files without entries are read as before, and readers ignore any content of a `stats.expressionStats` member that doesn't have the form Per-file Entries defines. |
| Checkpoint writer that doesn't know the feature | For the latest version, fails cleanly: the writer feature keeps it from writing the table. A checkpoint that it writes for an earlier version may lack entries, which loses skipping but gives no wrong result. The proposed [Checkpoint Protection][checkpoint-protection] feature forbids such checkpoints for versions before `delta.requireCheckpointProtectionBeforeVersion`. |
| Reader that doesn't implement this feature, table that also supports `adaptiveMetadata` | Works correctly: it ignores the stats structs in `content_stats` for field IDs that no column has, as [Protocol Evolution][protocol-evolution] requires clients to ignore unrecognized fields. |
| Writer that changes column values in valid rows without rewriting the file, as the proposed [Column Updates RFC][column-updates] allows | Works correctly: such a re-add is not unchanged, so it keeps none of the source's entries (Writer Requirements). |

**Delta Kernel.** For acceptance, `protocol_rfcs/README.md` asks for at least some discussion,
ideally a prototype, of the feature's feasibility in Delta Kernel. Kernel leaves expression
evaluation to the engine that uses it, so a reader built on Kernel may ignore the registry and the
entries. To use an entry, it checks the conditions of [Reader
Requirements](#reader-requirements-for-expression-statistics). In that check, the implementation
that evaluates the function is the engine that uses Kernel, and that engine must evaluate the
predicate's function with the behavior that the registration's function name identifies. Kernel's
data skipping today handles predicates that compare a column with a literal, so using entries needs
a new skipping path for predicates that apply a function to columns.

No Writer Requirement needs a writer to evaluate a registration's function. A writer that can't
evaluate it still keeps the entries that Writer Requirements require it to keep, on unchanged
re-adds, in checkpoints and in log compaction files. After a delete through a deletion vector, it
sets `stats.tightBounds` to `false`, unless it recomputes the per-column statistics and every entry
it keeps, and it may drop the entries that it can't recompute. On a table that also supports
`adaptiveMetadata`, it follows [Expression Statistics with Adaptive
Metadata](#expression-statistics-with-adaptive-metadata). Computing entries is only recommended, for
a writer's own registrations. A writer that adds a registration assigns its ID as it assigns a new
column's ID.

## Interactions with other features

| Feature | Interaction |
|-|-|
| [Column Mapping][column-mapping] | Required, in mode `id` or `name` (see Enablement). Column arguments are ID references to a column's `delta.columnMapping.id`, as Iceberg's stored expressions reference columns by field ID, so a rename keeps registrations valid, but a dropped and re-added column, which gets a new `delta.columnMapping.id`, makes them stale. Registration IDs are field IDs that `delta.columnMapping.maxColumnId` also covers, so no column gets a registration's ID (see Changes to existing sections). |
| [Deletion Vectors][deletion-vectors] | Entries follow `stats.tightBounds`, as per-column statistics do (see Per-file Entries). A re-add that makes a deleted row valid again is not unchanged, so it keeps none of the source's entries. |
| [Checkpoints][checkpoints] (classic, multi-part, [V2][v2-checkpoint], sidecars) | Entries of registrations in the registry are kept in `stats`, and still-valid entries in `stats_parsed` when the checkpoint writes that field, typed by each registration's `resultType` (see Per-file Entries and Writer Requirements). On a table that supports `adaptiveMetadata`, writers write none of these checkpoints except that feature's standalone checkpoints (see Expression Statistics with Adaptive Metadata). |
| [Log Compaction Files][log-compaction-files] | Compaction files keep the `expressionStats` member of each `add` unchanged. |
| [Metadata Cleanup][metadata-cleanup] and VACUUM | None: the feature adds no files. |
| [VACUUM Protocol Check][vacuum-protocol-check] | None: the feature adds no files, and the check covers this writer feature like any other. |
| [Version Checksum File][version-checksum-file] (`.crc`) | None: the registry is a `domainMetadata` action, and entries are part of `add` statistics, which the existing checksum rules cover. |
| [Action Reconciliation][action-reconciliation] | None beyond domain reconciliation (see Removing the feature for log compaction files): the latest registry wins, and entries follow their `add`. |
| [Row Tracking][row-tracking] | None: a re-add that only publishes entries follows Row Tracking's rules for recommitted `add` actions. Materialized row tracking columns aren't in the schema, so they can't be arguments. |
| [Change Data Feed][change-data-feed] | Change data files have no statistics. A re-add that only publishes entries sets `dataChange` to `false` (see Writer Requirements). By the definitions of `dataChange` in [Add File and Remove File][add-file-and-remove-file], an `add` or `remove` action whose `dataChange` is `false` adds or deletes no rows, so change data readers read no changes from it. |
| [Append-only Tables][append-only-tables] | None: a re-add that only publishes entries changes no data and sets `dataChange` to `false` (see Writer Requirements), which append-only tables allow. |
| [Domain Metadata][domain-metadata] | The registry is the system-controlled domain `delta.expressionStats`, which writers that don't implement the feature must not modify. |
| [In-Commit Timestamps][in-commit-timestamps] | None: the feature adds no field to `commitInfo`. |
| [Type Widening][type-widening] | Widening an argument column changes its type, so the registration becomes stale. |
| [Generated Columns][generated-columns], [`CHECK` Constraints][check-constraints], [Column Invariants][column-invariants], [Default Columns][default-columns], [Identity Columns][identity-columns] | None: entries only describe values, and registrations don't constrain them. |
| [Clustered Table][clustered-table] and partitioning | A clustering rewrite keeps no entries; the writer collects new ones for its own registrations, as Writer Requirements recommend. Partition columns can be arguments; each row's value is the partition value. |
| [Per-file Statistics][per-file-statistics] and data skipping | Entries hold the statistics that Per-file Statistics defines for a column of the result type, with the same encoding, tightness and reader handling (see Per-file Entries). |
| [Iceberg Compatibility V1][iceberg-compat-v1] and [V2][iceberg-compat-v2], [IcebergCompatV3][iceberg-compat-v3] (proposed), [IcebergWriterCompatV1][iceberg-writer-compat-v1] (proposed), `icebergWriterCompatV3` (no published RFC; its allowlist is in the [Delta Kernel source][kernel-iceberg-writer-compat-v3]) | IcebergCompatV1, V2 and V3 don't exclude this feature. IcebergWriterCompatV1 and `icebergWriterCompatV3` allow only the features on their allowlists, and this one isn't on them. Entries aren't keyed by column, so a conversion that maps per-column statistics to Iceberg has no column to map them to. |
| [Catalog-managed Tables][catalog-managed-tables] | None: registry updates and statistics-only re-adds are ordinary commits. They change no data layout, so they are not [maintenance operations][maintenance-operations] that the managing catalog must permit. |
| CLONE and RESTORE | A clone into a new table may copy registrations with their IDs. A clone that replaces an existing table gives every registration it copies a new ID, and drops all other entries from the `add` actions it copies. A RESTORE copies no registration from the restored version, so it keeps the table's current registrations, unless it removes the feature. A restored `add` action keeps only the entries whose registration in the restored version's registry is equal to the one with that key in the current registry (see Writer Requirements and Removing the feature). |
| [Collated String Type][collated-string-type] (proposed), [Variant Data Type][variant-data-type], [Timestamp without Timezone][timestamp-ntz], other types | A collation change makes a registration stale. Entries are separate from the Collated String Type RFC's per-column `statsWithCollation`, and a collation library version that changes results is another behavior. A variant column can be an argument, and `variant` can be a result type. An entry with a variant result can have the statistics that Per-file Statistics defines for a variant column: a null count and, where the table enables variant shredding, per-path bounds. A result type must be one the table's protocol allows, such as `timestamp_ntz` only with `timestampNtz`, and must be primitive on a table that also supports `adaptiveMetadata` (see Registry). |
| [Iceberg V4 Adaptive Metadata Tree][adaptive-metadata] (`adaptiveMetadata`, proposed) | Supported together if that RFC allows stats structs for registration IDs, as it does for its file metadata fields, whose field IDs also come from `delta.columnMapping.maxColumnId` ("Stats structs are also written for field IDs that do not belong to any schema column"). A registration's `resultType` must then be primitive, as that RFC gives stats structs only to leaf (primitive) columns (see Registry). `content_stats` carries each entry in the stats struct for its registration's ID, as if it were a column's statistics, under that RFC's rules for per-column statistics, including its `tightStats` flag, which marks a file's per-column statistics as tight or wide (see Expression Statistics with Adaptive Metadata). |
| [Column Updates][column-updates] (proposed) | A re-add that changes values in valid rows is not unchanged, so it keeps none of the source's entries (Writer Requirements). |
| [Materialize Partition Columns][materialize-partition-columns] | None: an entry over a partition column uses the file's partition value, which that feature says readers should keep reading from the `add` action. |
| [Checkpoint Protection][checkpoint-protection] (proposed) | None beyond that feature's rule that writers must not create a checkpoint for a version before `delta.requireCheckpointProtectionBeforeVersion` unless they support all of the features in the table protocol at that version. Such a checkpoint follows this feature's checkpoint requirements when that protocol includes Expression Statistics. A checkpoint for an earlier version at or after `delta.requireCheckpointProtectionBeforeVersion` can come from a writer that doesn't implement this feature, and may then lack entries (see Compatibility). |
| [Column Mapping Usage Tracking][column-mapping-usage-tracking] (proposed) | None beyond the Column Mapping row: that feature's rule that a new column's physical name contain a UUID, once a column has been dropped or renamed, doesn't affect registrations, whose column arguments are ID references. |
| [Concurrent Identity Columns][concurrent-identity-columns] (proposed) | None: it changes how identity values are allocated, not what an entry means. Identity columns can be arguments. |
| [Interval Types][interval-types], [Nanosecond Timestamps][nanosecond-timestamps], [User-Defined Types][user-defined-types], [File Data Type][file-type] (all proposed) | Interval and nanosecond timestamp columns can be arguments. Results of these types get the statistics that Per-file Statistics, as those RFCs change it, allows for such a column, and an interval result gets only a null count. The Interval Types RFC says that "readers must not perform data skipping over interval fields", so readers don't use the entries of a registration with an interval column argument or result (see Reader Requirements). User-defined type and `file` columns can be neither arguments nor results, as their types are neither primitive nor `variant`. |
| [Geospatial Types][geospatial-types] (proposed in delta-io/delta#8335) | None: the protocol defines no geospatial type. |
| [Clustering by Expressions][clustering-expressions] (proposed in delta-io/delta#6737) | Conflicts as written: that RFC also writes statistics into a member named `expressionStats` of `stats`, but as members keyed by its own signatures. This feature's readers ignore those members, and its writers may drop them (see Per-file Entries). A revision of that RFC, or an RFC that replaces it, is expected to build its statistics on this feature's entries. |
| [Iceberg Native V4][iceberg-native-v4] (proposed in delta-io/delta#7374) | Can't be used together: that RFC rejects enablement while a writer feature outside its allowlist is present, and the allowlist doesn't include this feature. |
| [Parquet Encryption][parquet-encryption] (proposed in delta-io/delta#7470) | That RFC forbids per-file statistics for encrypted columns, and column statistics in Delta metadata files under uniform encryption (all columns encrypted with the footer key), because they may reveal sensitive information. This RFC extends that rule to entries: on a table with both features, writers must not publish an entry whose registration has a column argument that is encrypted in the entry's data file, nor any entry for a data file written with uniform encryption (see Writer Requirements). |
| [Invisible Columns][invisible-columns] (proposed in delta-io/delta#7732) | On a table with that feature, column arguments resolve against that RFC's complete data schema, which merges the visible and invisible schemas, so they can name invisible columns. Those columns get per-column statistics under the normal rules, and entries over them follow this RFC's rules. |
| Float16 (delta-io/delta#6557), unsigned integer (#7106), DECFLOAT (#7722) and parameterized-precision timestamp (#7135) types (all proposed) | Each adds primitive types, so a column of one can be an argument, and the type can be a result type where the table's protocol allows it. An entry gets the statistics that Per-file Statistics allows for a column of the type, unless the type's RFC limits them (DECFLOAT allows only a null count). The encoding table in [Registry](#registry) lists none of these types, so a registration with a literal of one of them is stale. |

## Concurrency

Two overlapping transactions that both write the `delta.expressionStats` domain conflict ([Domain
Metadata][domain-metadata]), so registry updates are never lost. A writer that adds a registration
equal to an existing one (see [Writer Requirements](#writer-requirements-for-expression-statistics))
creates a duplicate with another ID. Both are valid, and a reader can use the entries of either, so
the duplicate costs only space and the work of computing its entries. A registration identifies one
behavior, so entries for a behavior that no registration identifies yet need a new registration.
This happens, for example, after an upgrade that changes a writer's behavior. The writer that
publishes those entries can add the registration in the same commit. The registry changes whenever
writers start publishing entries for a new behavior, not only when the table gets a new expression.
If a writer publishes entries while another commit removes their registration or makes it stale,
readers ignore those entries. A re-add that publishes entries is checked for conflicts like any
other re-add of a file.

A commit that adds a registration also raises `delta.columnMapping.maxColumnId`, which changes the
`metaData` action. Two overlapping transactions that both change that property conflict (see [Writer
Requirements](#writer-requirements-for-expression-statistics)). Otherwise, for example, one that
adds a registration and one that adds a column could assign the same field ID. On a table that also
supports `adaptiveMetadata`, this holds for log commits and manifest commits alike, even where that
RFC lets a manifest commit incorporate an overlapping log commit. The protocol doesn't require a
transaction that changes no metadata to fail because an overlapping commit changed only
`delta.columnMapping.maxColumnId`, so an implementation can let it commit. The cost of taking
registration IDs from that property is this metadata change in every commit that adds a
registration.

## Alternatives considered

- Statistics under a function name that doesn't identify one behavior, such as an `upper` that each
  engine uses for its own `upper`. Readers would return wrong results whenever two engines, or two
  versions of one engine, compute the function differently.
- Leaving the choice of function names entirely to implementations. Two implementations that each
  named their own `upper` function `upper` would share a name for different behaviors, and their
  readers would use each other's entries. A catalog in which only one owner defines names, which
  [Function Names](#function-names) requires, avoids that without any coordination.
- Requiring a published definition for every function name. Every implementation would then have to
  publish its behaviors. Readers still couldn't rely on a definition, because nothing checks that an
  implementation computes what its definition says. An owner that wants to publish the definitions
  of its catalog's functions can do so outside the table.
- Defining each function in the protocol. This is impossible where the behavior depends on a
  library, or on rules that only an implementation defines. Where Iceberg's specifications already
  define a function, such as `truncate`, the protocol refers to that definition through the
  function's Iceberg function reference (see [Function Names](#function-names)) instead.
- Naming the functions that Iceberg's specifications define in each implementation's own catalog.
  Implementations that evaluate such a function identically would then use each other's entries only
  if they agreed on a name outside the protocol.
- Giving an input that a function's definition doesn't declare as a parameter, such as the Unicode
  version of an `upper` with one parameter, as an extra literal argument or in a separate
  configuration object. An implementation that maps the expression to its own functions would pass
  the extra argument to a function that doesn't take it, and Iceberg's expression serialization has
  no place for a configuration object. The function name fixes such an input instead (see [Function
  Names](#function-names)).
- Requiring or recommending that writers publish entries for every currently valid registration
  that they implement, so that writers with different settings converge on the registered behaviors.
  A registration can give a setting, such as a time zone, as a literal argument, where its
  function's definition declares the setting as a parameter. Every writer that implements such a
  registration can then compute its entries. Each such registration would then cost each of those
  writers one more evaluation of the function per row. Writers are instead asked to publish entries
  for their own registrations, and may publish others (see [Writer
  Requirements](#writer-requirements-for-expression-statistics)). The cost is that a reader uses
  only the entries of writers whose settings and release give the same registrations as its own,
  unless a writer chooses to compute others.
- Generated columns. They work today, but change the schema and store the expression's result in
  every row.
- No table feature. The protocol rules it out: "Any system-controlled domain that imposes additional
  requirements on the writer is a breaking change, and must be part of a writer table feature"
  ([Writer Requirements for Domain Metadata][writer-requirements-for-domain-metadata]). Without one,
  writers that don't know entries would also drop them on re-adds. Nothing would stop a writer from
  keeping them while changing a file's values, for example through a re-add that makes a deleted row
  valid again, which would give wrong results.
- A reader-writer feature. It would lock out readers that merely don't use entries, and gain
  nothing, because the reader requirements bind only readers that use entries.
- Merging the input files' entries when files are rewritten. Every compacting writer would need a
  merge algorithm. Entries of behaviors that no writer computes any more would stay forever, and
  bounds would be wide after clustering.
- Keeping entries on every re-add that keeps the data file. This is unsafe when the re-add makes
  valid a row that the existing bounds don't cover.
- Letting writers drop the entries of stale registrations whenever they re-add a file unchanged or
  write a checkpoint's JSON `stats`, so that those entries go away sooner. A writer can't tell
  whether such entries still mean something to a reader. A registration can become valid again, for
  example when a collation change is undone, and one that is stale because of a field that this
  specification doesn't define can mean something to a reader that knows the field. Writers can
  still drop these entries where Writer Requirements allow it, for example once their registration
  leaves the registry. The typed `stats_parsed` field carries only still-valid entries, because it
  types each entry by its registration's `resultType`, which a stale registration need not have in
  a form that the table's protocol allows.
- Keeping a registration valid when [Type Widening][type-widening] widens a column argument. Readers
  convert the values of files written before the change to the wider type, which can change a
  function's result. The shortest round-trip decimal string of the `float` nearest 0.1 is `0.1`, and
  that of the same value as a `double` is `0.10000000149011612`. Whether results change depends on
  the behavior, which the protocol doesn't define, so the registration becomes stale.
- Reading entries as wide whatever `tightBounds` says. Under the one tightness flag per file that
  [apache/iceberg#18585][iceberg-tight-stats] adopted for Iceberg format version 4, every file with
  entries would then have to be marked as not tight.
- Literal values in function names, such as `h3_cell_7`. Every value would need its own name, and
  nothing would say which part of a name is a value.
- A JSON form of this RFC's own for the expression, mapped to Iceberg's. An implementation that
  maintains Iceberg metadata would need the mapping in both directions, and the mapping can't be
  one-to-one, because Delta has integer types that Iceberg lacks. With Iceberg's serialization and
  ID references, a writer that maintains Iceberg metadata can carry the references and literals of
  `expr` into a stats-only field's expression unchanged. Only the recorded types and collations and
  the result type stay outside `expr`, and the registration ID can be the stats-only field's ID.
- Random registration IDs. A writer that copies registrations from another table could then keep
  their IDs, since random IDs collide only with negligible probability. But `content_stats` and
  Iceberg's [stats-only fields][iceberg-stats-fields] identify fields only by field ID. So on a
  table that supports `adaptiveMetadata`, each registration would also need a field ID, mapped to
  it in the registry. A commit would have to add these mappings when the table starts to support
  that feature. With registration IDs that are field IDs, a writer that copies registrations into an
  existing table gives them new IDs instead (see [Writer
  Requirements](#writer-requirements-for-expression-statistics)).
- Tables without column mapping, with name references to columns. Registration IDs come from
  `delta.columnMapping.maxColumnId`, which only column mapping keeps, and name references would need
  rules of their own for renames and for enabling column mapping. Requiring column mapping has a
  cost: a table without column mapping can't support this feature unless it enables column mapping,
  which readers that don't support column mapping can't read.
- Forbidding a table to support both Expression Statistics and `adaptiveMetadata`. No table that
  adopts `adaptiveMetadata` could keep expression statistics.
- Leaving the fold of entries into `content_stats` to `adaptiveMetadata`. Only this feature knows
  which registrations exist and when a reader may use an entry.
- Registration IDs from a separate counter in the registry, in a range that column IDs never use.
  Adding a registration would then update only the domain, not the metadata. But Column Mapping
  would have to keep column IDs out of that range. The approach would also differ from the [File
  Data Type RFC][file-type] and from `adaptiveMetadata`'s file metadata fields, which both take
  field IDs from `delta.columnMapping.maxColumnId`. Iceberg's stats-only fields take them from the
  table's `last-column-id`. The cost of using `maxColumnId`, a metadata change in every commit that
  adds a registration, is small (see Concurrency).
- Keeping the registry when the feature is removed, so that entries survive a removal. While the
  feature is removed, no writer is bound by its rules for entries, so an entry can become untrue,
  for example through a re-add that makes a deleted row valid again. Readers would use that entry
  once the feature is added back. An enablement epoch, recorded in the registry and in each entry,
  would keep such entries out at a higher cost. Removing the registry follows the precedent of [Type
  Widening][type-widening], whose removal also requires cleaning up the feature's metadata.
- Declaring each registration as an Iceberg [stats-only field][iceberg-stats-fields], under its
  registration ID, so that Iceberg writers keep the entries on a table that is also maintained as an
  Iceberg table. What a table's Iceberg metadata contains is up to the feature that maintains it,
  not to this one. The `adaptiveMetadata` RFC says that it "does not enable Iceberg reader/writer
  access to the table", and `icebergNativeV4` can't be used together with this feature.

## Open questions

None.

--------

> ***Add a new section after the [Type Widening][type-widening] section.***

# Expression Statistics

The Expression Statistics feature lets a table keep per-file statistics on expressions, such as
`upper(name)`. Writers register the expressions they keep statistics for in the table's registry,
and files store a minimum, a maximum and a null count of their results. Readers can use these
statistics to skip files, as they use the per-column statistics of [Per-file
Statistics][per-file-statistics]. The same function can compute different results in different
implementations. For example, the result of `upper` depends on the version of the Unicode standard
that the implementing library follows, because newer versions give some letters an uppercase form.
So a registration's function name identifies one behavior: what the function computes for every
value of its arguments. A reader uses only the entries of registrations whose behavior is the one
with which it evaluates the predicate's function. Whether a reader can use an entry depends on the
predicate as the reader evaluates it, after any rewrite the reader applies. [Reader
Requirements](#reader-requirements-for-expression-statistics) give the conditions.

The key words MUST, MUST NOT, SHOULD and MAY in this section are to be interpreted as described in
[BCP 14][bcp14] when, and only when, they appear in all capitals.

## Enablement

To support this feature:

- The table MUST be on Writer Version 7.
- The feature `expressionStats-dev` MUST exist in the table `protocol`'s `writerFeatures`.
- The feature `domainMetadata` MUST exist in the table `protocol`'s `writerFeatures`.
- The table MUST support [Column Mapping][column-mapping], and its table property
  `delta.columnMapping.mode` MUST be `id` or `name`.

The feature has no table property: when it is supported, it is active. A writer MAY add the feature
in any commit after which the table meets these requirements, including the commit that adds the
first registration, unless [Compatibility with other features](#compatibility-with-other-features)
forbids it. The commit that adds the feature MUST:

- include a `domainMetadata` action for the `delta.expressionStats` domain whose `removed` field is
  `false`, even if its registry has no registrations; and
- leave `delta.columnMapping.maxColumnId` no less than every registration ID under which a file of
  the table carries an entry. A file carries an entry under an ID if a key of the `expressionStats`
  member of its JSON `stats` names that ID or, on a table that supports `adaptiveMetadata`, if its
  `content_stats` has a stats struct for that ID and no column has it.

[Removing the feature](#removing-the-feature) says why. A writer MUST NOT include a `domainMetadata`
action for the `delta.expressionStats` domain whose `removed` field is `false` in a commit after
which the table does not support the feature. Writers MUST NOT set `delta.columnMapping.mode` to
`none`, or remove the `columnMapping` feature, in a commit after which the table supports this
feature. Writers MAY leave the files already in the table without entries.

## Terminology

- An **expression** is a function applied to specific columns, and possibly to literal values, such
  as `upper(name)` or `substring(name, 1, 3)`. A registration records each literal value, such as a
  format string or a resolution, as a **literal argument**: an argument whose value the registration
  records with its type, instead of reading it from each row (see [Registry](#registry)). A function
  can also be a composition of functions, such as
  `cast(variant_get(v, '$.ts', 'string') AS timestamp)`. Such a composition is registered under one
  function name, with the composition's column and literal arguments in order (here `v`, `'$.ts'`
  and `'string'`), plus any literal argument for a parameter that the function's definition declares
  for a setting that the composition depends on, such as the time zone that the cast uses. Its
  behavior is then that of the whole composition.
- A **registration** names one expression in the table's registry, under a **registration ID**,
  which is a field ID (see [Registry](#registry)).
- A **behavior** of a function is the full mapping, for a row, from the values of its arguments
  (column values and literal values alike) to the function's result for that row, including NULL
  handling and errors. For a given behavior, the result depends only on those values, so one
  behavior covers every literal value. A setting that changes a function's results, such as a
  session's time zone, selects another behavior, unless the function's definition declares the
  setting as a parameter, which a literal argument then gives. A function whose result for a row
  can change between evaluations with the same argument values, such as one that reads the current
  time, has no behavior in this sense. So no function name identifies it, and no entry describes
  it.
- A **function name** is the function reference in a registration's expression (see
  [Registry](#registry)). It identifies one behavior, so it fixes every setting that changes the
  function's results, unless the name's definition declares the setting as a parameter (see
  [Function Names](#function-names)). This specification defines no function: the behavior that a
  function name identifies is the one that Iceberg's specifications give a function of the reserved
  catalog `iceberg_functions`, and otherwise the one that the name's **owner**, the one party that
  defines names in the name's catalog, gives it.
- An implementation **implements** a registration if it evaluates the registration's expression, for
  every value of its column arguments (see [Registry](#registry)), with the behavior that the
  registration's function name
  identifies, applied to those values and to the values of the registration's literal arguments.
- A registration is one of an implementation's **own registrations** under given settings if the
  implementation implements it, and every setting or version that the registration fixes, such as a
  time zone or a Unicode version, has the value that the implementation uses under those settings
  when a query applies the function without stating that value: the session's time zone for a cast,
  or the Unicode version that the implementation's `upper` follows. A registration fixes a setting
  or a version through its function name, or through a literal argument that, by the definition of
  its function name, stands for it. Own registrations depend on the implementation and its settings,
  not on who owns the function name. Under a session that uses UTC, for instance, a registration of
  a cast whose time zone argument is `UTC` is one of the implementation's own registrations. One
  whose time zone argument is `America/Los_Angeles` isn't, although the implementation may implement
  both. A registration that fixes no setting or version, such as one of
  `iceberg_functions.truncate`, is one of the own registrations of every implementation that
  implements it.
- An **entry** is one file's minimum, maximum and null count, each optional, for one registration.
- A writer **publishes** an entry when it writes the entry into the statistics of an `add` action,
  whether it computed the entry or copied it from another action.
- An **entry key** names an entry in a file's statistics: a registration ID, written in decimal (see
  [Per-file Entries](#per-file-entries)).
- A **valid row** of a logical file is a row of its data file that its deletion vector, if any, does
  not delete.
- A **re-add** is an `add` action for a data file that the table contains or once contained, at the
  same path and without rewriting the file, for example to change its deletion vector or its
  statistics, or to restore it.
- The **default collation** of a string is the collation it has when the schema records none, which
  compares strings by the binary order of their UTF-8 encoding (see the [Collated String Type
  RFC][collated-string-type]).
- The **statistics population** of an entry is the set of rows whose results the entry describes. It
  contains every valid row of the logical file, and it can also contain rows that the file's
  deletion vector deletes.
- A **still-valid entry** is an entry whose registration is in the registry and valid: for a reader,
  in the snapshot it reads, and for a writer, in its current snapshot (see [Registry](#registry)).

A registration pins every input that changes an expression's results. The protocol defines its
column arguments, with the types and collations that it records, and its literal arguments, and
checks the column arguments against the schema. The definition that the function name identifies
fixes any other input, such as a library version or a session's time zone, unless it declares the
input as a parameter, which a literal argument then gives.

Three actions use these terms:

- **Registering an expression:** a writer adds a registration to the registry (see
  [Registry](#registry)). Its function name identifies the expression's behavior; registering
  computes no entry and changes no data file.
- **Collecting statistics for a registration:** a writer that implements the registration, when it
  writes or re-adds a data file, computes an entry for the registration and publishes it under the
  registration's ID (see [Per-file Entries](#per-file-entries)). [Writer
  Requirements](#writer-requirements-for-expression-statistics) recommend this for a writer's own
  registrations and allow it for the others it implements.
- **Using entries:** a reader skips files, or computes a result, from the entries of a registration
  whose expression the predicate computes as the reader evaluates it (see [Reader
  Requirements](#reader-requirements-for-expression-statistics)).

A writer can collect, and a reader can use, a registration's entries only if it implements the
registration.

## Schema

The feature adds two objects. The **registry** is the JSON object that the `configuration` string of
the [domain metadata][domain-metadata] action for the domain `delta.expressionStats` serializes. The
`expressionStats` object is part of a file's statistics, and [Per-file Entries](#per-file-entries)
defines it together with its form in checkpoints. The registry has the following field:

Field Name | Data Type | Description | optional/required
-|-|-|-
expressions | Array of registrations | The table's registrations, which [Registry](#registry) defines. | optional

A table has no registrations in any of these cases:

- it has no `delta.expressionStats` domain;
- the domain's `configuration` is not a JSON object;
- the registry has no field `expressions`, or that field is not an array.

## Registry

The registry's field `expressions` holds the table's registrations (see [Schema](#schema)).

A registration has the following fields:

Field Name | Data Type | Description | optional/required
-|-|-|-
id | Int | The registration ID: a field ID, a positive 32-bit integer that [Writer Requirements](#writer-requirements-for-expression-statistics) assign as [Column Mapping][column-mapping] assigns a new column's ID. | required
expr | Object | The expression: an apply expression in the [JSON serialization][iceberg-expressions-json] of [Iceberg's expressions spec][iceberg-expressions], in the form described below. | required
resultType | String | The data type of the function's result: a primitive type or `variant`, written as the table schema writes the type ([Schema Serialization Format][schema-serialization-format]), with no collation. | required
referenceTypes | Map[String, Object] | The recorded type and collation of each column that `expr` references, keyed by reference key (see below). | required

The field `expr` has the form `{"type": "apply", "function": F, "arguments": [A, ...]}`. `F` is the
registration's function name (see [Terminology](#terminology)): a function reference in any form
that Iceberg's serialization allows, such as
`{"catalog": "iceberg_functions", "identifier": ["truncate"]}` (see [Function
Names](#function-names)). Two function names are equal if they have the same catalog (or both have
none) and the same identifier parts in the same order, in whichever form Iceberg's serialization
writes them. A string is a one-part identifier with no catalog. For readability, this specification
writes a function name with a catalog as the catalog and the identifier's parts joined with `.`,
such as `iceberg_functions.truncate`. The arguments `A` are values for the parameters that the
function's definition declares, in their order, and at least one is a column argument. Each is one
of the following:

- A **column argument**: an **ID reference** to a column, `{"type": "reference", "id": N}`, where
  `N` is the column's `delta.columnMapping.id`. Its **reference key** is `N` as a decimal string
  without leading zeros. The column is a field that the schema root reaches through struct fields
  only, not through an array element or a map key or value.
- A literal argument: `{"type": "literal", "value": V, "data-type": T}`, where `T` is an Iceberg
  type from the table below and `V` is a value of that type. NULL, NaN and infinite values have no
  encoding.

No other expression, such as a nested apply, is an argument. Each member of `referenceTypes` has the
following fields:

Field Name | Data Type | Description | optional/required
-|-|-|-
type | String | The column's data type, which is the type of the values the function receives: a primitive type or `variant`, written like `resultType`. | required
collation | String | The collation of a string-typed column, written exactly as the table schema records it (see the [Collated String Type RFC][collated-string-type]). Absent for the default collation. | optional

A literal argument's `data-type` is the Iceberg type in the second column of the following table,
and its **Delta type** is the type in the first column. Its `value` is encoded as Iceberg's [JSON
single-value serialization][iceberg-single-value] encodes a value of that Iceberg type:

Type | data-type | Encoding of value | Example
-|-|-|-
`boolean` | `boolean` | JSON boolean | `true`
`integer` | `int` | JSON integer | `7`
`long` | `long` | JSON integer | `7`
`float`, `double` | `float`, `double` | JSON number | `1.5`
`decimal(p,s)` | `decimal(P,S)` | JSON string with exactly `s` digits after the decimal point, and no decimal point when `s` is 0 | `"14.20"`
`string` | `string` | JSON string | `"yyyy-MM-dd"`
`binary` | `binary` | JSON string of hexadecimal digits | `"000102ff"`
`date` | `date` | JSON string, ISO-8601 | `"2017-11-16"`
`timestamp` | `timestamptz` | JSON string, ISO-8601 with microseconds and the offset `+00:00` | `"2017-11-16T22:31:08.123456+00:00"`
`timestamp_ntz` (timestamp without time zone) | `timestamp` | JSON string, ISO-8601 with microseconds and no offset | `"2017-11-16T22:31:08.123456"`

Delta's `byte` and `short` have no Iceberg type, so no literal argument has these types. Where the
table says more than Iceberg's text, the table applies. Readers and writers MUST decode an integral
or decimal literal to its exact value, not through a binary floating-point type, which can't hold
every `long` or `decimal` value. A writer that computes an entry MUST compute it from the decoded
values of the literal arguments. Two literal arguments are equal if they have the same `data-type`
and equal decoded values of that type, with no conversion to another type. So `1.5` and `1.50` are
equal `double` literals. For `float` and `double`, `0.0` and `-0.0` are different values. Strings
are equal only if their UTF-8 bytes are. A string literal argument has the default collation. How
the function combines it with a collated argument is part of the function's behavior.

Take a table in column mapping mode `name` whose column `name` has `delta.columnMapping.id` 3, and
whose struct column `address` has a `string` field `city` with `delta.columnMapping.id` 5 and the
collation `ICU.tr`. Its `delta.columnMapping.maxColumnId` is 11. The following `configuration`,
shown decoded, registers `upper(name)`, `lower(name)` and `upper(address.city)`, and the commit that
adds them sets `delta.columnMapping.maxColumnId` to 14. The function names are those of an
implementation that names its functions in the catalog `example_engine`. Its functions
`upper_unicode_15_1` and `lower_unicode_15_1` follow version 15.1 of the Unicode standard and take
one parameter, so the owner's definitions of these names fix the version. The third registration
records the collation. The IDs, catalog, names, version and collation identifier are illustrative.

```json
{
  "expressions": [
    {"id": 12,
     "expr": {"type": "apply",
              "function": {"catalog": "example_engine", "identifier": ["upper_unicode_15_1"]},
              "arguments": [{"type": "reference", "id": 3}]},
     "resultType": "string",
     "referenceTypes": {"3": {"type": "string"}}},
    {"id": 13,
     "expr": {"type": "apply",
              "function": {"catalog": "example_engine", "identifier": ["lower_unicode_15_1"]},
              "arguments": [{"type": "reference", "id": 3}]},
     "resultType": "string",
     "referenceTypes": {"3": {"type": "string"}}},
    {"id": 14,
     "expr": {"type": "apply",
              "function": {"catalog": "example_engine", "identifier": ["upper_unicode_15_1"]},
              "arguments": [{"type": "reference", "id": 5}]},
     "resultType": "string",
     "referenceTypes": {"5": {"type": "string", "collation": "ICU.tr"}}}
  ]
}
```

In the log, the `configuration` is this object serialized as a JSON string. With only the first
registration, the action is:

```json
{"domainMetadata":{"domain":"delta.expressionStats","configuration":"{\"expressions\":[{\"id\":12,\"expr\":{\"type\":\"apply\",\"function\":{\"catalog\":\"example_engine\",\"identifier\":[\"upper_unicode_15_1\"]},\"arguments\":[{\"type\":\"reference\",\"id\":3}]},\"resultType\":\"string\",\"referenceTypes\":{\"3\":{\"type\":\"string\"}}}]}","removed":false}}
```

A later registration of `substring(name, 1, 3)` on the same table gets the ID 15. It has one column
argument and two literal arguments, for parameters that the definition of
`example_engine.substring` declares:

```json
{"id": 15,
 "expr": {"type": "apply",
          "function": {"catalog": "example_engine", "identifier": ["substring"]},
          "arguments": [{"type": "reference", "id": 3},
                        {"type": "literal", "value": 1, "data-type": "int"},
                        {"type": "literal", "value": 3, "data-type": "int"}]},
 "resultType": "string",
 "referenceTypes": {"3": {"type": "string"}}}
```

Because column arguments are ID references, `expr` has the form of the expression of an Iceberg
[stats-only field][iceberg-stats-fields]. A reader that implements the registration can use its
entries for the predicate `substring(name, 1, 3) = 'act'`, where `1` and `3` are `integer` literals,
but not for `substring(name, 1, 4) = 'acti'`, whose second literal argument differs (see [Reader
Requirements](#reader-requirements-for-expression-statistics)).

A registration is **valid** in a snapshot if all of the following hold, and **stale** otherwise,
whether or not it was valid in an earlier snapshot:

- it has every required field and no field that this specification doesn't define, each field it has
  is of the type and form described, and no other registration in the registry has the same `id`;
- its `id` is no greater than `delta.columnMapping.maxColumnId`, and no field of the schema has it
  as its `delta.columnMapping.id` or in its `delta.columnMapping.nested.ids`;
- `expr`, its function reference and its arguments, and each member of `referenceTypes` have no
  field that this specification doesn't define;
- its `resultType` is a primitive type or `variant`, and the table's protocol allows a column of
  that type in that snapshot;
- on a table that supports `adaptiveMetadata`, its `resultType` is a primitive type, because that
  feature's RFC gives stats structs only to leaf (primitive) columns, and `variant` is not a
  primitive type;
- every argument of `expr` is a column argument or a literal argument, with exactly the members of
  that form, and at least one is a column argument;
- for every literal argument, `data-type` is one of the Iceberg types in the table above, and
  `value` is a valid encoding of a value of that type;
- for every column argument, `referenceTypes` has a member whose key is exactly its reference key
  and whose `type` is a primitive type or `variant`, and `referenceTypes` has no member for any
  other key;
- for every column argument, the reference resolves in that snapshot's schema to exactly one field:
  the field, reached from the schema root through struct fields, whose `delta.columnMapping.id` is
  `N`. On a table that supports [Invisible Columns][invisible-columns], that schema is that RFC's
  complete data schema;
- for every column argument, the resolved field's data type equals the recorded `type`, and its
  collation is the recorded `collation`, or the default collation when `collation` is absent.

A field that this specification doesn't define makes a registration stale because it could change
what the registration means to a reader that knows the field.

For a writer, the **current snapshot** is the snapshot that its commit produces or, when it writes a
checkpoint, the snapshot that the checkpoint represents. The registry is the registry of the current
snapshot, and a registration is **currently valid** if it is valid in the current snapshot.

## Function Names

Function names obey one rule:

> **A function name identifies exactly one behavior across all implementations.**

Two different behaviors never share a function name, whether they belong to different
implementations or to different releases of one implementation. One behavior can have several
function names. Implementations MUST choose and use function names so that the rule holds, and
readers MAY rely on it.

The definition of a function name declares the function's parameters, and a registration's
arguments are values for exactly those parameters. The function name fixes every other input that
changes the function's results, such as the Unicode version that an `upper` with one parameter
follows. So a release that changes such an input uses another function name, and a registration
gives another value for an input only where the definition declares that input as a parameter.
Implementations compare function names only for equality (see [Registry](#registry)). They MUST
NOT infer from the spelling of a function name which behavior it identifies or which values it
fixes.

A function that [Appendix A of Iceberg's expressions spec][iceberg-functions] defines in the
reserved catalog `iceberg_functions`, such as `truncate`, has the function name `iceberg_functions.`
followed by the one element of its Iceberg identifier, spelled as Appendix A spells it (for example,
`iceberg_functions.truncate`). That name identifies the behavior that Iceberg's definition gives the
function for the arguments that the definition accepts, in the expressions spec and in the table
spec sections that Appendix A refers to, both at Iceberg commit `2234c549`, which this RFC cites. A
registration with such a name whose arguments the definition doesn't accept has no behavior, and
writers publish no entries for it (see below). Implementations MUST NOT use a function name in the
catalog `iceberg_functions` for any other behavior.

A writer MUST NOT publish an entry for a registration whose function name is in the catalog
`iceberg_functions` unless the definition accepts the registration's arguments: their number and
order, their types, and their kind, where a parameter such as `truncate`'s width must be a literal
argument. For these checks, a literal argument has the type of its `data-type`. A column argument
has the Iceberg type that the table in [Registry](#registry) maps its Delta type to, and a type that
the table doesn't list has no Iceberg type. A writer also MUST NOT publish one unless the
registration's `resultType` maps to the type that the definition gives for these arguments, and each
string column argument has the default collation.

Any other function name MUST be in a catalog in which only one party, the name's owner, defines
names. The reserved catalog `sql_functions`, which Iceberg's expressions spec uses "for functions
defined by the SQL standard", is not such a catalog. An example is a catalog named after a domain
name that the owner controls, as [Iceberg's expressions spec][iceberg-expressions] lets engines
document and use a catalog name for their built-in functions. The owner decides which behavior each
of its names identifies and which parameters it declares, and can publish those definitions outside
the table. A function name without a catalog, such as `upper`, refers to a function of the catalog
that stores the table, as Iceberg's expressions spec reads a reference without a catalog. Several
implementations can read and write a table in one catalog, so such a name doesn't say which
implementation's `upper` it means. Writers MUST NOT add a registration whose function name has no
catalog or is in the catalog `sql_functions`, and readers MUST NOT use the entries of such a
registration.

A reader that uses a registration's entries relies on every writer that computed them implementing
the registration. Nothing in the table shows whether a writer did, and readers are never required to
use entries, so each implementation decides, per function name, whether to use them.

## Per-file Entries

A file's [statistics][per-file-statistics] can contain an `expressionStats` object with the
following fields, each mapping entry keys to values:

Field Name | Data Type | Description | optional/required
-|-|-|-
minValues | Object | Each entry's minimum, encoded as [Per-file Statistics][per-file-statistics] encodes the minimum of a column whose type is the registration's `resultType`. | optional
maxValues | Object | Each entry's maximum, encoded likewise. | optional
nullCount | Object | Each entry's null count, a non-negative integer. | optional

An entry key is the ID of the entry's registration as a decimal string without leading zeros, for
example `12`. A member whose name has another form is malformed and is not an entry. Each of an
entry's minimum, maximum and null count is optional. A `remove` action's statistics can carry the
same object, copied from the `add`; readers use entries only from `add` actions.

A reader that uses entries MUST ignore:

- any member of the `expressionStats` object other than these three fields;
- any of these fields whose value is not a JSON object; and
- any value that is not encoded as [Per-file Statistics][per-file-statistics] encodes that
  statistic for a column of the registration's `resultType`.

When they re-add a file or write a checkpoint, writers MAY drop:

- any member of the `expressionStats` object other than these three fields;
- any of these fields whose value is not a JSON object;
- any member of these fields whose name is not an entry key; and
- any value of a still-valid entry that is not encoded in that way.

The requirements for keeping entries in [Writer
Requirements](#writer-requirements-for-expression-statistics) don't apply to these members and
values. Where those requirements keep an entry that is not still valid, writers keep it whatever the
encoding of its values.

An entry under the key `<id>` describes the results that the behavior identified by the function
name of registration `<id>` produces on the file's rows, for the registration's arguments: each
row's values of its column arguments, with the types and collations that the registration records,
and the values of its literal arguments. A partition column's value in a row is the file's partition
value, read as [Partition Value Serialization][partition-value-serialization] specifies. A variant
column's value is the logical variant value, however the file shreds it. Such an entry meets both of
these conditions:

- That behavior produces a result, which can be NULL but not an error, for every row of the entry's
  statistics population. If a row of the population has no result, the file has no entry under this
  key.
- The entry's `minValues`, `maxValues` and `nullCount` are the statistics that [Per-file
  Statistics][per-file-statistics] defines for a column whose type is the registration's
  `resultType` and whose value in each row is the row's result, a string result having the default
  collation. They have that section's encoding and its tight and wide meanings, including its
  footnote on shortened string bounds and truncated timestamp bounds. Readers interpret them as they
  interpret the statistics of such a column. An entry has only the statistics that Per-file
  Statistics, as other features change it, allows for such a column, and a reader uses them only
  where it may use such a column's statistics.

`stats.tightBounds` describes entries as it describes per-column statistics (on a table that
supports `adaptiveMetadata`, see also [Expression Statistics with Adaptive
Metadata](#expression-statistics-with-adaptive-metadata)). When it marks the statistics as tight,
as it does when it is `true` or absent, each entry's statistics population is exactly the valid
rows. When it marks them as wide, the population can also include rows that the deletion vector
deletes. A delete can make entries no longer tight, and every entry that a writer publishes MUST
meet this section's definition. So, on a table that supports this feature, a writer that deletes
rows of a file with entries through a deletion vector sets `stats.tightBounds` to `false`, unless
it recomputes the per-column statistics and every entry it keeps. It can drop the entries that it
can't recompute (see [Writer Requirements](#writer-requirements-for-expression-statistics)).

For example, a two-row file of the table in the [Registry](#registry) example, with `name` values
`active` and `Inactive`, holds entries for the `upper(name)` and `lower(name)` registrations,
computed by an implementation that implements both. In the decoded statistics, `name` is the
column's physical name:

```json
{
  "numRecords": 2,
  "tightBounds": true,
  "minValues": {"name": "Inactive"},
  "maxValues": {"name": "active"},
  "nullCount": {"name": 0},
  "expressionStats": {
    "minValues": {"12": "ACTIVE", "13": "active"},
    "maxValues": {"12": "INACTIVE", "13": "inactive"},
    "nullCount": {"12": 0, "13": 0}
  }
}
```

A reader whose `upper` has the behavior that `example_engine.upper_unicode_15_1` identifies can skip
this file for the predicate `upper(name) = 'ZOE'`, because `ZOE` is greater than the maximum
`INACTIVE`. A reader whose `upper` follows another Unicode version gives other results for some
strings, so it cannot use this entry. It can use the entries of a registration whose function name
identifies the behavior of its own `upper`, if the table has one.

In the `stats_parsed` field of a [checkpoint][checkpoints], `expressionStats` is a struct with the
fields `minValues`, `maxValues` and `nullCount`. Each of them is a struct with one field for each
registration that is in the registry and currently valid, named by the registration's entry key.
The field is null for an `add` without that entry, so all parts and sidecars of one checkpoint have
the same fields. A struct that would have no field is omitted, and so is `expressionStats` when all
three are. The type of a minimum or maximum is the `resultType` of the key's registration, and a
null count is a `long`. A reader that uses entries MUST treat an `expressionStats` field of
`stats_parsed` that does not have this form as absent. Because the field carries only still-valid
entries, a checkpoint that writes statistics only in `stats_parsed` keeps no entries of stale
registrations. A registration that becomes valid again then has no entries in the files that such a
checkpoint describes until writers compute them. For the file above:

```text
|-- stats_parsed: struct
|    |-- ...
|    |-- expressionStats: struct
|    |    |-- minValues: struct
|    |    |    |-- 12: string
|    |    |    |-- 13: string
|    |    |    |-- 14: string
|    |    |    |-- 15: string
|    |    |-- maxValues: struct
|    |    |    |-- 12: string
|    |    |    |-- 13: string
|    |    |    |-- 14: string
|    |    |    |-- 15: string
|    |    |-- nullCount: struct
|    |    |    |-- 12: long
|    |    |    |-- 13: long
|    |    |    |-- 14: long
|    |    |    |-- 15: long
```

The fields `14` and `15` are null for this file, which has no entries for those registrations.


## Expression Statistics with Adaptive Metadata

This section applies to tables that support both Expression Statistics and
[`adaptiveMetadata`][adaptive-metadata], which also requires column mapping in mode `id` or `name`.
On such a table, a file's statistics are in the `stats` of its `add` action while the file is only
in the log. Once the file is folded into the metadata tree, they are in the `content_stats` of its
manifest entry. `content_stats` holds stats structs under struct field IDs that the
`adaptiveMetadata` RFC derives from field IDs, as 10000 + 200 x the field ID (see its Content Stats
section). A registration ID is a field ID. So a file's entry for a registration is kept in the stats
struct for the registration's ID, as a column's statistics are kept in the stats struct for the
column's ID.

For a file in the metadata tree, its `add` action in a snapshot (the one that the rules for re-adds
refer to) is the one that the `adaptiveMetadata` RFC reconstructs from its manifest entry, with its
entries taken from `content_stats` as described below. As the `adaptiveMetadata` RFC requires,
writers write no classic or V2 checkpoints of such a table, other than the standalone checkpoints
that it defines. For the entries of the file actions that it carries, a standalone checkpoint
follows the checkpoint rule in [Writer
Requirements](#writer-requirements-for-expression-statistics).

For example, the registrations `upper(name)` and `lower(name)` of the table in
[Registry](#registry) have the IDs 12 and 13. Take the file of [Per-file
Entries](#per-file-entries). When it is folded into the metadata tree, its `upper(name)` entry goes
into the stats struct for field ID 12, whose struct field ID is 12400 (10000 + 200 x 12). The
stats struct has the lower bound `ACTIVE`, the upper bound `INACTIVE` and a null value count of 0.

Where the `adaptiveMetadata` RFC's rules for per-column statistics in `stats` differ from [Per-file
Statistics][per-file-statistics], those rules apply to entries as to a column of the registration's
`resultType`. An entry is tight exactly when such a column's statistics in the same file would be,
and its bounds are encoded as that column's would be. The deletion-vector rule of [Per-file
Entries](#per-file-entries) applies to each flag with which the `adaptiveMetadata` RFC marks
per-column statistics as tight or wide, as it applies to `stats.tightBounds`.

On such a table, writers MUST follow these rules:

- A writer that folds an `add` action into the metadata tree MUST carry each still-valid entry of
  the action into the stats struct for its registration's ID, without dropping it or recomputing it
  from the data. It MAY drop the action's entries that are not still valid. Each still-valid entry
  is converted as the `adaptiveMetadata` RFC converts the statistics of a nullable column of the
  registration's `resultType` with that field ID, including that RFC's widening of the timestamp
  maximums of legacy files:
  - the minimum becomes the lower bound;
  - the maximum becomes the upper bound; and
  - the null count becomes the null value count.
- A writer that copies or rewrites a manifest entry, for example during manifest compaction, MUST
  keep the stats struct of each still-valid entry. That RFC has the same rule for the stats structs
  of its file metadata fields.
- A writer that converts a manifest entry's `content_stats` back to `stats` MUST carry each
  still-valid entry from the stats struct for its registration's ID to that registration's entry
  key, without dropping or recomputing it. It converts the entry back as that RFC converts a
  column's statistics. It MAY omit entries from the statistics of a `remove` action.
- The `adaptiveMetadata` RFC defines legacy files, files whose `stats` have no `tightStats`, and
  their timestamp maximums may be truncated. A writer that writes `tightStats` in the `stats` of an
  `add` action for a file that was a legacy file MUST first fix each entry it keeps whose
  `resultType` is `timestamp` or `timestamp_ntz`. A fixed entry's minimum and maximum are valid
  lower and upper bounds, as that RFC requires for such columns. The writer fixes an entry by
  recomputing it or by widening its maximum, for example by adding 1 millisecond. Otherwise it MUST
  drop the entry, as an exception to the rules that keep entries.
- The conflict rule for `delta.columnMapping.maxColumnId` in [Writer
  Requirements](#writer-requirements-for-expression-statistics) holds even where the
  `adaptiveMetadata` RFC would let a manifest commit incorporate an overlapping log commit's
  changes.

A reader that uses an entry from `content_stats` MUST take it from the manifest entry of the data
file (`content_type` DATA), not from a `DATA_MANIFEST` entry, whose statistics summarize a leaf
manifest, and only from the stats struct for its registration's ID. [Reader
Requirements](#reader-requirements-for-expression-statistics) apply to such an entry as to one in
`stats`.

## Reader Requirements for Expression Statistics

Readers need not read the registry or use entries. A reader MUST NOT use an entry to skip a file for
a predicate unless all of the following hold:

- the table supports the Expression Statistics feature;
- the entry is a [still-valid entry](#terminology);
- the registration's function name has a catalog, and that catalog is not `sql_functions` (see
  [Function Names](#function-names));
- the predicate, as the reader evaluates it, applies a function, which can be a composition (see
  [Terminology](#terminology)), directly to the values of each column argument of the registration,
  as read under the snapshot's schema;
- no other operation, not even an implicit cast or a change of collation, comes between a column and
  the function, so that a string column argument reaches the function in the collation that the
  registration records;
- that function's result type, ignoring any collation, is the registration's `resultType`;
- for every value of the registration's column arguments, the predicate's function, under the
  settings with which the reader evaluates the predicate, gives the result that the registration's
  expression gives: the result of the behavior that the registration's function name identifies (see
  [Function Names](#function-names)), for those values and for the values of the literal arguments,
  whether the predicate gives those values as literals, such as `1` and `3` in
  `substring(name, 1, 3)`, or the reader's settings or release give them, such as a time zone or a
  Unicode version;
- neither the registration's `resultType` nor any of its column arguments has an interval type, as
  the [Interval Types RFC][interval-types] says that "readers must not perform data skipping over
  interval fields";
- the entry's key is the registration's entry key.

A reader finds the registrations whose entries it can use through their function names and literal
arguments. For example, take a registration whose function name's definition declares the time zone
as a parameter, and which gives `America/Los_Angeles`. In a session that uses that zone, a reader
whose predicate takes the time zone from its session can use the registration's entries. It needs
its function to give the results that the function name identifies for that zone. In a session that
uses UTC, it can't, because its results differ. A reader uses an entry's statistics as
it uses per-column statistics of a column whose values are the function's results. A reader that
uses an entry for anything other than skipping a file, such as computing a minimum from statistics,
MUST meet the same conditions for the expression it computes. Such a reader MUST NOT treat an
entry's values as exact unless it could treat per-column statistics as exact, for example a null
count when `stats.tightBounds` marks the statistics as tight. Readers MUST ignore malformed keys.
The minimum and maximum of a string result are in binary order, so a reader MUST NOT use them for
comparisons that disagree with binary order.

Readers that use entries also follow [Per-file Entries](#per-file-entries), which says which members
and values they ignore. On a table that supports `adaptiveMetadata`, they follow [Expression
Statistics with Adaptive Metadata](#expression-statistics-with-adaptive-metadata), which says where
they take entries from.

## Writer Requirements for Expression Statistics

When Expression Statistics is supported (when the `writerFeatures` field of a table's `protocol`
action contains `expressionStats-dev`), then:

- A writer that adds a registration MUST give it an ID that is greater than
  `delta.columnMapping.maxColumnId` in the snapshot that its commit is based on. The ID MUST also be
  greater than every field ID in that snapshot's schema and registry, including each field's
  `delta.columnMapping.id` and the IDs in `delta.columnMapping.nested.ids`. The same commit MUST set
  `delta.columnMapping.maxColumnId` to a value not less than every ID that it assigns. Writers MUST
  treat two overlapping transactions that both change `delta.columnMapping.maxColumnId` as
  conflicting.
- Writers MUST NOT set `delta.columnMapping.maxColumnId` lower than it is in the snapshot that their
  commit is based on, also in a RESTORE or a REPLACE. With the rule above, a new registration then
  never takes the ID of a registration that the table has had since the feature was last added.
- A writer that creates a table as a clone of a version of another table MUST set
  `delta.columnMapping.maxColumnId` no lower than that version's. It MAY copy that version's
  registry with its IDs unchanged, together with that version's `add` actions.
- A writer that replaces a table with a clone of a version of another table MUST drop from the
  copied `add` actions every entry whose key is the entry key of no registration that it copies. It
  MUST also do one of the following for each registration that it copies from that version:
  - give it a new ID, greater than `delta.columnMapping.maxColumnId` both in the snapshot that the
    commit is based on and in the copied version, and re-key its entries in every copied `add`
    action under the new ID; or
  - not copy it, and drop its entries from the copied `add` actions.
- Writers MUST NOT copy registrations from another table in any other case.
- A writer MUST NOT copy into the registry a registration from any version of the same table other
  than the one that its commit is based on, for example when it restores an earlier version. So a
  RESTORE brings back no registration that the table removed, whether by a commit that removed it
  or by removing the feature.
- Writers SHOULD add only registrations that they implement, with the argument types that the
  function takes and the result type it produces for them.
- Writers MUST NOT change a registration, including any of its fields that this specification does
  not define, and MUST keep any member of the registry object that they don't recognize.
  Registrations are added and removed by commits that update the `delta.expressionStats` domain.
- Writers SHOULD reuse a currently valid registration equal to the one they would add, instead of
  adding another. Two registrations are equal if all of the following hold:
  - their function names are equal (see [Registry](#registry));
  - they have the same number of arguments;
  - in each position, they have either the same column argument or equal literal arguments; and
  - they have the same `resultType` and `referenceTypes`.
- Writers MUST follow the rules for writers in [Function Names](#function-names), including that a
  registration they add has a function name with a catalog.
- Every entry a writer publishes MUST meet the definition in [Per-file Entries](#per-file-entries),
  however the writer obtained its values.
- On a table that also supports the `parquetEncryption` feature of the
  [Parquet Encryption RFC][parquet-encryption], a writer MUST NOT publish an entry whose
  registration has a column argument that is encrypted in the entry's data file, nor any entry for a
  data file written with uniform encryption (all columns encrypted with the footer key), as that RFC
  forbids per-file statistics for encrypted columns and, under uniform encryption, column statistics
  in Delta metadata files.
- A writer SHOULD publish, for every data file it writes, including files produced by rewrites, an
  entry for each of its own currently valid registrations under the settings with which it writes
  the file, such as its session's time zone (see [Terminology](#terminology)), unless a row of the
  entry's statistics population has no result (see [Per-file Entries](#per-file-entries)) or the
  rule above for Parquet Encryption forbids the entry.
- A writer MAY publish entries for any other currently valid registration that it implements. The
  requirements below for keeping entries apply whether or not it implements the entry's
  registration.
- A writer that re-adds a file unchanged MUST keep every entry of the **source** `add` whose key is
  the entry key of a registration in the registry, whether the registration is valid or stale,
  except as the next item allows. It keeps an entry by copying it unchanged or, for a still-valid
  entry, by replacing it with a new entry under the same key. A re-add is unchanged when every valid
  row of the new `add` is a valid row of the source `add`, with the same value in every column. The
  source `add` is the file's `add` in the snapshot that the writer's commit is based on or, when the
  writer restores the file to an earlier table version, the file's `add` in that version. A re-add
  with no source `add` is not unchanged. When the source `add` is in an earlier version, the writer
  compares registries. It keeps an entry only if that version's registry has a registration with the
  entry's key that is equal (see above) to the one with that key in the registry of the snapshot
  that its commit is based on.
- A writer that re-adds a file unchanged and marks its statistics as tight MAY drop any of the
  source's entries that it doesn't recompute, since every entry it keeps must then be tight. This
  exception doesn't apply when the source `add` marks its statistics as tight and has the same
  valid rows as the new `add`, because the source's entries are then tight already.
- A re-add that changes the value of any column in a valid row of the new `add`, or that makes valid
  a row that the source `add` deletes, is not unchanged. Like a rewrite, it MUST NOT keep any of the
  source's entries, so every entry that it publishes is one that it computes for the new `add`.
- A writer that re-adds a file that the table contains, to publish entries without changing its
  valid rows or their values, MUST set `dataChange` to `false` on the `add` action, since such an
  action only adds statistics ([Add File and Remove File][add-file-and-remove-file]). The commit's
  other `add` and `remove` actions then also have `dataChange` set to `false`, because that section
  requires all of a commit's `add` and `remove` actions to have the same value. On a table that also
  supports `adaptiveMetadata`, a commit whose actions only add statistics MUST also set
  `commitInfo.dataChange` to `false`, as the `adaptiveMetadata` RFC requires.
- A writer MAY drop an entry whose key is the entry key of no registration in the registry, whenever
  it re-adds a file or writes a checkpoint.
- A writer that writes a checkpoint MUST write the following entries of each `add` action as they
  are, without recomputing them, in each form of statistics that it writes for that action:
  - in the JSON `stats` field, every entry whose key is the entry key of a registration in the
    registry;
  - in the typed `stats_parsed` field, every still-valid entry, typed as described in [Per-file
    Entries](#per-file-entries).
- A writer that writes a [log compaction file][log-compaction-files] MUST keep the `expressionStats`
  object of each `add` action that it includes unchanged.
- On a table that also supports `adaptiveMetadata`, writers MUST also follow the rules of
  [Expression Statistics with Adaptive Metadata](#expression-statistics-with-adaptive-metadata).
- Writers MUST also follow the rules for writers in [Enablement](#enablement) and [Removing the
  feature](#removing-the-feature).

## Removing the feature

In the version that removes `expressionStats-dev` from the `writerFeatures` field of the table's
`protocol` action, whatever command commits it, including a RESTORE, the writer MUST remove the
`delta.expressionStats` domain if the table has it, with a `domainMetadata` action whose `removed`
field is `true`. Writers MUST treat two overlapping transactions as conflicting if one removes the
feature and the other writes the `delta.expressionStats` domain, so that no registration outlives
the removal. The writer MAY leave every entry unchanged. From that version on, no entry's key names
a registration in the registry, so no reader uses an entry. Later registrations don't give such an
entry a meaning again, for three reasons:

- a registration from before the removal can't be brought back (see below);
- a new registration's ID is above every ID under which a file of the table carries an entry (see
  below); and
- a writer that restores a file from an earlier version keeps only the entries whose registrations
  in the two versions are equal (see [Writer
  Requirements](#writer-requirements-for-expression-statistics)).

Readers of earlier versions, for example through time travel, still see those versions' registries
and entries, which describe those versions' files.

When the feature is added again, the registry holds none of the registrations from before the
removal. A writer MUST NOT bring back into the registry a registration that the table had before the
feature was removed. A RESTORE meets this rule without inspecting the table's history, because it
copies no registration. A writer that copies registrations from another table into this one meets it
too, because it gives them new IDs or doesn't copy them (see [Writer
Requirements](#writer-requirements-for-expression-statistics)). A clone into another table is not
affected, because it copies registrations, if at all, together with the `add` actions of one version
of its source.

Two rules for the commit that adds the feature ([Enablement](#enablement)) keep old entries unused
after the feature is added again:

- It writes the `delta.expressionStats` domain. [Action Reconciliation][action-reconciliation]
  excludes tombstones, so a log compaction file whose range includes the removal leaves out the
  domain's tombstone. A snapshot built from such a file and an earlier checkpoint can then show the
  registry from before the removal. While the table doesn't support the feature, readers don't use
  entries. Once the feature is added again, that commit's domain replaces the old registry.
- It leaves `delta.columnMapping.maxColumnId` no less than every registration ID under which a file
  of the table carries an entry, as Enablement defines it. While the table doesn't support this
  feature, nothing in this specification keeps its column mapping from being turned off and on
  again, which can make the property restart lower. The rule keeps a new registration from taking
  the ID of an entry from before the removal. Meeting it can take the writer one pass over the
  statistics of the table's files.

The requirements of [Writer Requirements](#writer-requirements-for-expression-statistics) and of
[Expression Statistics with Adaptive Metadata](#expression-statistics-with-adaptive-metadata),
including those for entries, apply only to tables that support the feature. While a table that
supports `adaptiveMetadata` does not support this feature, the stats structs of its entries also
stay in `content_stats`. While no column has their field IDs, readers ignore them, because no
registration has those IDs and [Protocol Evolution][protocol-evolution] makes other clients ignore
unrecognized fields.

## Compatibility with other features

- **Adaptive metadata.** A table can support both Expression Statistics and the `adaptiveMetadata`
  feature of the [Iceberg V4 Adaptive Metadata Tree RFC][adaptive-metadata]; [Expression Statistics
  with Adaptive Metadata](#expression-statistics-with-adaptive-metadata) gives the rules.
- **IcebergWriterCompatV1 and V3.** The [IcebergWriterCompatV1 RFC][iceberg-writer-compat-v1]
  requires every enabled feature of a table with `icebergWriterCompatV1` to be on its allowlist,
  which does not include `expressionStats-dev`, so such tables can't support Expression Statistics.
  Writers MUST NOT add Expression Statistics to a table that supports `icebergWriterCompatV3`, or
  `icebergWriterCompatV3` to a table that supports Expression Statistics. That feature has no
  published RFC, and its allowlist in Delta Kernel doesn't include `expressionStats-dev` either.
- **Iceberg Native V4.** The proposed [Iceberg Native V4 RFC][iceberg-native-v4] rejects enablement
  while a writer feature outside its allowlist is present, and the allowlist doesn't include
  `expressionStats-dev`, so the two can't be used together.

## Examples

The sections above include the main examples. The two below show edge cases. Their IDs and their
catalog, `example_engine`, are illustrative, and each column's physical name is its name.

**A registration that becomes stale.** A table registers `abs(qty)`, as `example_engine.abs`, for
its `integer` column `qty`, whose `delta.columnMapping.id` is 2:

```json
{"id": 7,
 "expr": {"type": "apply",
          "function": {"catalog": "example_engine", "identifier": ["abs"]},
          "arguments": [{"type": "reference", "id": 2}]},
 "resultType": "integer",
 "referenceTypes": {"2": {"type": "integer"}}}
```

If [Type Widening][type-widening] later changes `qty` to `long`, the reference resolves to a field
of type `long`, not the `type` that `referenceTypes` records, so the registration is stale from that
version on. Readers don't use entries under its key. A writer that wants statistics for `abs(qty)`
again adds a new registration with a new ID, such as 9, whose `referenceTypes` records the type
`long` for `qty` and whose `resultType` is `long`.

**A file with no entry for one registration.** A table has two registrations of `to_date(s)` for its
`string` column `s`, both with the result type `date`: `example_engine.to_date(s, 'error')` under
the ID 5, and `example_engine.to_date(s, 'null')` under the ID 6. The second argument is a literal
for a parameter that the definition of `example_engine.to_date` declares. It says what the function
does with a string that isn't a date: `'error'` raises an error, and `'null'` returns NULL. A
two-row file holds the `s` values `2026-10-01` and `not a date`. For the first registration, the
function raises an error for `not a date`, so one row of the statistics population has no result,
and the file has no entry under its key. For the second, the entry's minimum and maximum are both
`2026-10-01`, and its null count is 1. The decoded statistics are:

```json
{
  "numRecords": 2,
  "minValues": {"s": "2026-10-01"},
  "maxValues": {"s": "not a date"},
  "nullCount": {"s": 0},
  "expressionStats": {
    "minValues": {"6": "2026-10-01"},
    "maxValues": {"6": "2026-10-01"},
    "nullCount": {"6": 1}
  }
}
```

## Changes to existing sections

Besides adding the new section above, three existing sections change, as shown below:

- Writer Requirements for Column Mapping, in the body;
- Checkpoints, in the body;
- Per-file Statistics, in the Appendix.

> ***Add a paragraph after the list in [Writer Requirements for Column
> Mapping][writer-requirements-for-column-mapping]***

<ins>When the [Expression Statistics](#expression-statistics) feature is supported,
`delta.columnMapping.maxColumnId` also covers the registration IDs of the `delta.expressionStats`
domain (see [Writer Requirements for Expression
Statistics](#writer-requirements-for-expression-statistics)). Writers must not assign an ID that a
registration in that domain holds to any column or nested field of the schema, and must not set
`delta.columnMapping.mode` to `none`.</ins>

> ***Change to the `stats_parsed` item of [Checkpoints][checkpoints]***

 - stats_parsed: The stats can be stored in their [original format](#Per-file-Statistics). This
   field needs to be written when statistics are available and the table property:
   `delta.checkpoint.writeStatsAsStruct` is set to `true`. When this property is set to `false`
   (which is the default), this field should be omitted from the checkpoint. <ins>When the table
   supports Expression Statistics, the `expressionStats` field of `stats_parsed` is typed as
   [Per-file Entries](#per-file-entries) describes.</ins>

> ***Add a paragraph after the table of global statistics in [Per-file
> Statistics][per-file-statistics], before the paragraph that begins "For any logical file where
> `deletionVector` is not `null`"***

<ins>When the [Expression Statistics](#expression-statistics) feature is supported, a file's
statistics can also contain an `expressionStats` object, which [Per-file
Entries](#per-file-entries) defines. `tightBounds` then also describes the entries in that
object.</ins>

## Appendix changes

> ***Add a new row to the [Valid Feature Names in Table Features][valid-feature-names] table.***

Feature | Name | Readers or Writers?
-|-|-
[Expression Statistics](#expression-statistics) | `expressionStats-dev` | Writers only

The feature adds no table property, so the Table Properties table doesn't change.

> ***Regenerate the table of contents with doctoc. It adds entries for the Expression Statistics
> section and its subsections, and for In-Commit Timestamps and Type Widening, which the current
> table of contents lacks.***

[type-widening]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#type-widening
[per-file-statistics]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#per-file-statistics
[domain-metadata]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#domain-metadata
[writer-requirements-for-domain-metadata]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#writer-requirements-for-domain-metadata
[schema-serialization-format]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#schema-serialization-format
[checkpoints]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#checkpoints-1
[log-compaction-files]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#log-compaction-files
[valid-feature-names]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#valid-feature-names-in-table-features
[protocol-evolution]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#protocol-evolution
[add-file-and-remove-file]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#add-file-and-remove-file
[collated-string-type]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/collated-string-type.md
[adaptive-metadata]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/iceberg-v4-metadata.md
[iceberg-writer-compat-v1]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/iceberg-writer-compat-v1.md#allowed-supported-list-of-features
[kernel-iceberg-writer-compat-v3]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/kernel/kernel-api/src/main/java/io/delta/kernel/internal/icebergcompat/IcebergWriterCompatV3MetadataValidatorAndUpdater.java#L104-L131
[bcp14]: https://www.rfc-editor.org/info/bcp14
[column-updates]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/column-updates.md
[materialize-partition-columns]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#materialize-partition-columns
[checkpoint-protection]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/checkpoint-protection.md
[column-mapping-usage-tracking]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/column-mapping-usage-tracking.md
[concurrent-identity-columns]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/concurrent-identity-columns.md
[interval-types]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/interval-types.md
[nanosecond-timestamps]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/nanosecond-timestamps.md
[user-defined-types]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/user-defined-types.md
[iceberg-tight-stats]: https://github.com/apache/iceberg/pull/18585
[iceberg-single-value]: https://github.com/apache/iceberg/blob/c285171ea8758378db2fc8e735ebbe59a5cde9b0/format/spec.md#json-single-value-serialization
[file-type]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/file-type.md
[iceberg-expressions]: https://github.com/apache/iceberg/blob/2234c549de60ae6bb9cf6f319dff0f6f94df76e3/format/expressions-spec.md
[iceberg-expressions-json]: https://github.com/apache/iceberg/blob/2234c549de60ae6bb9cf6f319dff0f6f94df76e3/format/expressions-spec.md#appendix-b-json-serialization
[iceberg-functions]: https://github.com/apache/iceberg/blob/2234c549de60ae6bb9cf6f319dff0f6f94df76e3/format/expressions-spec.md#appendix-a-iceberg-functions
[geospatial-types]: https://github.com/delta-io/delta/pull/8335
[partition-value-serialization]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#partition-value-serialization
[column-mapping]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#column-mapping
[writer-requirements-for-column-mapping]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#writer-requirements-for-column-mapping
[iceberg-stats-fields]: https://github.com/apache/iceberg/blob/3ad26de2bd62600724d38d3428f65f4f7cde2586/format/spec.md#stats-only-fields
[deletion-vectors]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#deletion-vectors
[v2-checkpoint]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#v2-checkpoint-table-feature
[metadata-cleanup]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#metadata-cleanup
[vacuum-protocol-check]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#vacuum-protocol-check
[version-checksum-file]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#version-checksum-file
[action-reconciliation]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#action-reconciliation
[row-tracking]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#row-tracking
[change-data-feed]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#add-cdc-file
[append-only-tables]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#append-only-tables
[in-commit-timestamps]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#in-commit-timestamps
[generated-columns]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#generated-columns
[check-constraints]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#check-constraints
[column-invariants]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#column-invariants
[default-columns]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#default-columns
[identity-columns]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#identity-columns
[clustered-table]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#clustered-table
[iceberg-compat-v1]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#iceberg-compatibility-v1
[iceberg-compat-v2]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#iceberg-compatibility-v2
[iceberg-compat-v3]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/protocol_rfcs/iceberg-compat-v3.md
[catalog-managed-tables]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#catalog-managed-tables
[variant-data-type]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#variant-data-type
[timestamp-ntz]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#timestamp-without-timezone-timestampntz
[clustering-expressions]: https://github.com/delta-io/delta/pull/6737
[iceberg-native-v4]: https://github.com/delta-io/delta/pull/7374
[parquet-encryption]: https://github.com/delta-io/delta/pull/7470
[invisible-columns]: https://github.com/delta-io/delta/pull/7732
[maintenance-operations]: https://github.com/delta-io/delta/blob/e2f22fa0368747456f27458e93e88bc1c0d94fe6/PROTOCOL.md#maintenance-operations-on-catalog-managed-tables

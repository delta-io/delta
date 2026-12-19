# Workload Based Variant Fields
**Associated Github issue for discussions: https://github.com/delta-io/delta/issues/8393**

This protocol change adds a new table property which can be used to identify variant fields for min/max stats collection.

## Feature summary

- Table feature name: No table feature. The property is only a hint, so readers and writers that ignore it still read and write the table correctly.

## Compatibility

| Case | Outcome |
|-|-|
| Old writer, table with this property | Works correctly. Each writer already chooses which variant fields it collects statistics on, so it can ignore the hint. |
| Checkpoint writer that doesn't know the property | Works correctly. The property is one entry in the `configuration` map of the `metaData` action, which a checkpoint writer copies whole. |

--------

***Update the `Table Properties` section***

> Please add an entry after the `delta.writePartitionColumnsToParquet` table property in the table with the description and details about the new `delta.workloadBasedVariantFields.deltaFileStatistics` table property.

Property | Description | Details
-|-|-
`delta.workloadBasedVariantFields.deltaFileStatistics` | List of variant columns optionally paired with paths indicating the list of variant fields writers COULD prioritize collecting data skipping statistics on if they support this table property and if physical constraints are evaluated to permit these stats. The same variant column name may be provided multiple times if the table is believed to benefit from stats in multiple fields within that column. The property by no means introduces an additional requirement for writers and instead acts as a hint. The purpose of the property is to list variant fields that could potentially benefit from data skipping stats based on filters that were used on the table in the past. Readers must not assume that the presence or absence of a field in the table property implies the presence or absence of stats on that field. | Comma separated list of logical column names optionally paired with [normalized JSON extraction paths](https://www.rfc-editor.org/rfc/rfc9535.html#name-normalized-paths) without the leading dollar sign (<span>$</span>). Column name-JSON path pairs must be separated by a colon (:). If the column identifier has special characters such as !@#<span>$</span>%^&*()+-={}\|[]:";'<>,.?/, it must be enclosed in backticks (\`) to escape the special characters. Paths to indicate variant columns nested within structs must be separated by periods (.). When the path being specified is the top-level variant itself (<span>$</span>), the column name alone is sufficient. Example value of table property: ``col_1:['top_level_field'],struct_col.`special,nested_col`:['object_field']['nested_field'],col3``

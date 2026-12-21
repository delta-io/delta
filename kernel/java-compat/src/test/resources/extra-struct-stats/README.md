This checkpoint-only table has 32 indexed long columns, followed by `cs_net_profit`,
`profit.with.dot`, a UTF-8 column name, and a nested `amount` field. Its configuration enables
struct checkpoint statistics and disables JSON checkpoint statistics.

`low.parquet` and `high.parquet` have bounds 1 and 100 respectively; `unknown.parquet` has no
statistics. Data files and JSON commits are intentionally absent: tests read only scan metadata.

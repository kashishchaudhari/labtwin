# Lakehouse scale test

1,029,079 events (1,006,375 telemetry readings, 3,289 runs, 124 campaigns over 125 days), on a 2 vCPU cloud container, single process.

| Step | Result |
|---|---|
| Ingest (validate, bronze + silver Parquet, checkpoint) | 14.5 s, 70,757 events/s |
| Build gold tables | 0.81 s |
| Source log (gzip JSON Lines) | 27.1 MB |
| Silver (typed Parquet, zstd) | 17.1 MB |
| Bronze (raw replay copy) | 27.1 MB |

| Query (DuckDB over Parquet) | Median of 5 |
|---|---|
| Steady-state temperature and pressure for one run (lookup) | 23.5 ms |
| Mean IR conversion per campaign (full scan + group by) | 218.9 ms |
| Pump C flow deviation vs command, every run (join + aggregate) | 201.7 ms |
| Quarantine rate by injected fault (gold) | 2.7 ms |
| One day of data (partition pruning) | 8.6 ms |

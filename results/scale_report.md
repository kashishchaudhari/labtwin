# Lakehouse scale test

1,027,885 events (1,005,210 telemetry readings, 3,285 runs, 125 campaigns over 125 days), on a 2 vCPU cloud container, single process.

| Step | Result |
|---|---|
| Ingest (validate, bronze + silver Parquet, checkpoint) | 13.5 s, 75,859 events/s |
| Build gold tables | 0.61 s |
| Source log (gzip JSON Lines) | 27.0 MB |
| Silver (typed Parquet, zstd) | 16.8 MB |
| Bronze (raw replay copy) | 27.0 MB |

| Query (DuckDB over Parquet) | Median of 5 |
|---|---|
| Steady-state temperature and pressure for one run (lookup) | 26.4 ms |
| Mean IR conversion per campaign (full scan + group by) | 259.7 ms |
| Pump C flow deviation vs command, every run (join + aggregate) | 257.9 ms |
| Quarantine rate by injected fault (gold) | 2.9 ms |
| One day of data (partition pruning) | 8.9 ms |

# Pipeline run report

Seed 7, 10 decisions, fault rate 0.3.

| | |
|---|---|
| Runs recorded | 12 |
| Accepted | 10 |
| Quarantined | 2 |
| Telemetry readings | 3672 |
| Raw files (SHA-256) | 36 |
| Quality checks | 120 |

## Quality checks

| Check | Severity | Passed |
|---|---|---|
| flow_matches_command | fail | 11/12 |
| gc_internal_standard | fail | 11/12 |
| ir_fit_residual | warn | 11/12 |
| ir_gc_agreement | warn | 11/12 |
| mass_balance | fail | 10/12 |
| steady_state_reached | fail | 12/12 |
| telemetry_spikes | warn | 9/12 |
| telemetry_valid | fail | 12/12 |
| temperature_stable | warn | 12/12 |
| values_physical | fail | 12/12 |

## Median stage latency (in-process, ms)

| Stage | ms |
|---|---|
| stream | 0.8 |
| persist | 21.9 |
| validate | 0.8 |
| learn | 263.1 |
| decide | 164.7 |
| data_to_decision | 350.2 |

# Broker benchmark

Redpanda v24.2.18 (docker-compose.yml), single node; 2 vCPU, Linux, broker and clients on the same host.

## Live streaming, paced like a real rig (40 decisions, 14,075 events)

The simulator computes a whole run in milliseconds, so in this mode the producer
releases each event when its rig time comes round (40 ms of
wall time per rig minute), as a physical rig would. The consumer follows the
topics in micro-batches that close after 0.2 s or 2,000 events (median
313 events). Latency per event, in milliseconds:

| Leg | p50 | p95 | p99 |
|---|---|---|---|
| produced to broker | 6.0 | 14.0 | 14.0 |
| broker to lake | 124.6 | 175.6 | 175.6 |
| produced to lake | 132.9 | 189.6 | 189.6 |

"produced" is the emit moment; "lake" means written to silver Parquet with the
checkpoint committed, i.e. queryable and safe from a crash.

## Live streaming, as fast as the simulator (40 decisions, 14,075 events)

| Leg | p50 | p95 | p99 |
|---|---|---|---|
| produced to broker | 599.0 | 2497.0 | 2976.0 |
| broker to lake | 123.6 | 182.3 | 446.3 |
| produced to lake | 689.9 | 2622.9 | 3076.9 |

Here events are produced in bursts while the CPU is busy simulating and planning,
so the first leg mostly measures how long an event waits for the producer's next
turn on the CPU (both share 2 vCPUs with the broker). The broker-to-lake leg is the
pipeline's own latency.

## Throughput (replaying the 1,029,079-event scale log)

| | |
|---|---|
| Produce (idempotent, lz4, acks=all) | 5.8 s, 178,468 events/s |
| Consume into the lake (validate, bronze + silver, checkpoint) | 15.9 s, 64,634 events/s |
| Every event consumed, accounting balanced | yes |
| Duplicate telemetry rows in silver | 0 |

## Crash between writing a batch and committing it

| | |
|---|---|
| Consumer exit code (injected crash) | 17 |
| Events committed before the crash | 1,500 |
| Telemetry rows after restart (deduplicated view / raw files) | 3,672 / 3,672 |
| Restart to caught up | 0.77 s |

The restarted consumer resumes from the lake's checkpoint, rewrites the
uncommitted batch onto the same file names, and continues: nothing lost, nothing
duplicated, even in the raw files.

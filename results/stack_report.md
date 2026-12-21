# Distributed stack vs single process

2 vCPU; broker, 3 services, lake consumer and API on one host. Distributed time runs from the API accepting the request to the
lake showing the campaign completed (planner -> rig -> gate -> planner for every run,
each hop a Kafka transaction, plus the lake consumer and the API read). Single-process
time includes starting Node.

| Campaign | Optimizer | Decisions / runs | Single process | Distributed | Overhead per run | Same results |
|---|---|---|---|---|---|---|
| lt-7-cb67afc3 | twin | 10 / 12 | 3.8 s | 6.1 s | 195 ms | yes |
| lt-9-cb67afc3 | hybrid | 12 / 14 | 5.6 s | 8.2 s | 187 ms | yes |
| lt-11-cb67afc3 | gp | 20 / 25 | 10.1 s | 15.8 s | 227 ms | yes |

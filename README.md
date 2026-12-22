# LabTwin: a simulated self-driving lab with a traceable data pipeline

A digital twin of a closed-loop flow chemistry rig (three VICI M6 pumps, a heated
coil reactor, inline FTIR, at-line GC-FID), plus the data layer an autonomous lab
needs: streamed telemetry, a quality gate that quarantines bad data before the
model learns from it, and full provenance from every AI decision to the raw
instrument files behind each result.

**Live demo:** https://kashishchaudhari.github.io/labtwin/ &nbsp;
[![CI](https://github.com/kashishchaudhari/labtwin/actions/workflows/ci.yml/badge.svg)](https://github.com/kashishchaudhari/labtwin/actions/workflows/ci.yml)

![screenshot](docs/screenshot.png)

## What it covers, and where each part stands

The project is organized around the four layers a self-driving lab's data platform
needs. Everything below runs and is tested in CI on every push; the last column says
what is still simulated or missing.

| Layer | What is built | How it is verified | Not done yet |
|---|---|---|---|
| **1. API & validation** | FastAPI with strict schemas (unknown fields, strings for numbers and NaN refused). A safety envelope in one contract: temperature, residence time, pump flow range, predicted pressure vs. rated pressure, boiling margin from ethanol's vapor pressure, reagent compatibility (e.g. acid + bleach → chlorine), wetted-material attack, and refusal of chemistry the twin isn't validated for. Unsafe jobs get a 422 listing every violation and never reach the queue; the planner and the rig enforce the same rules again (interlock). API keys map to tenants. | Python and JavaScript validators agree on 600 random jobs; unsafe jobs never published; a forged unsafe command written straight to the rig's queue is refused with no telemetry; every condition the optimizers can propose is inside the envelope | Envelope values are engineering defaults, not a certified safety case; no rate limits or user management beyond API keys |
| **2. Orchestration & telemetry** | Planner, scheduler, rig and quality-gate services connected only by Kafka (Redpanda), with exactly-once transactions. One physical rig shared by many tenants: the scheduler queues runs and serves tenants round robin. Campaign and run state machines (`contracts/state_machine.json`); every transition is an event, illegal ones throw. Real-time telemetry (temperature, pressure, three pump flows, IR conversion) plus a log of commanded device states (pumps, heater, back-pressure regulator, sample and diverter valves). | Runs never overlap on the rig; tenants alternate; results are identical to the single-process pipeline even when each of the five parts is SIGKILLed mid-campaign; every recorded history is a legal path | Services run as processes, not containers; one instance per service; no state snapshots (restart replays the input history) |
| **3. Ingestion & quality gates** | Inline FTIR as a high-frequency stream (a full 126-point spectrum four times per telemetry tick) and GC chromatograms that arrive separately with the GC's own clock. The gate assembles four streams per run in any order, aligns the GC injection with the nearest spectrum, measures clock skew, and runs 14 checks: 10 that decide what the twin learns from (pump stall, missing internal standard, mass balance, steady state…) and 4 ingestion checks (dropped spectra, gas bubbles in the IR cell, sampling before steady state, IR vs. GC at the aligned moment). Contract-checked lakehouse with quarantine. | 0 false flags on 20 clean runs; bubbles 20/20, fouled probe 18/20, a dropped spectrum and a 30 s clock skew detected; every injected fault caught 20/20; real plant data (PRONTO) through the same consumer | All instrument data is simulated except the PRONTO study; no real instrument drivers |
| **4. FAIR storage & provenance** | Raw files content-addressed by SHA-256 (JCAMP-DX spectra, GC CSVs, peak tables); every run as an ORD-style record linking to them; full lineage from decision to raw bytes. Versioned, content-hashed datasets with a manifest (data dictionary with units, license, lake position, contract hashes, code revision); a clean feature table for the ML loop; an example model trained on a pinned version records exactly what it used. | Raw files and dataset files re-hashed before serving (tampering gives 500); same content never makes a new version; feature tables contain only gate-approved runs; JCAMP-DX headers checked | ORD layout is not validated against the ORD protocol buffers; datasets live on local disk, not object storage; no DOIs |

The live demo is the same twin running entirely in the browser (static site, no
backend). The services, broker, lake and API run with Docker and Python; see
[Distributed stack](#distributed-stack).

### Also in the project

- **Design → Build → Test → Learn:** the planner picks conditions, the simulated rig runs them, IR and GC measure the result, the twin recalibrates and picks the next run
- **Four pluggable optimizers**, benchmarked head to head: physics twin, Gaussian-process Bayesian optimization, a hybrid of the two, and random search
- **Lakehouse:** bronze/silver/gold Parquet with a checkpointed, crash-safe consumer; DuckDB queries it; about 1M events in 15 s on 2 vCPUs
- **Real data:** 1.17M readings from the PRONTO multiphase-flow benchmark; real sensor glitches quarantined, schema drift reported
- **CI:** 29 JavaScript checks, the build, 34 Python tests and 10 tests against a live broker on every push, before deploying
- **3D rig** modeled in Blender, rendered with three.js

The case study is in [EXPERIMENT.md](EXPERIMENT.md): HCl-catalyzed esterification
driven to a 60% conversion target under an impurity limit.

## Run it

```bash
npm install
npm run dev          # http://localhost:5173
npm run verify       # 29 checks: physics, instruments, quality gate, ingestion, safety envelope, provenance, GP, optimizers
npm run pipeline     # headless campaign with random faults -> results/labtwin.sqlite + exports
npm run baseline     # 500 clean runs used to set the quality-gate thresholds
npm run benchmark    # 4 optimizers x 20 identical plants, 8- and 16-run budgets
npm run campaign     # 20 seeded campaigns vs an 81-run factorial screen
npm run build        # static site in dist/

pip install -r lakehouse/requirements.txt -r api/requirements.txt
pytest lakehouse/tests api/tests                                         # 34 tests: lake, PRONTO rows, safety envelope, API, datasets
python -m labtwin_lake consume results/events.jsonl.gz --lake /tmp/lake   # run from lakehouse/
python -m labtwin_lake gold --lake /tmp/lake

npm run broker:up                                    # Redpanda via Docker (docker-compose.yml)
python scripts/run_stack.py                          # planner, scheduler, rig, gate, lake consumer, API on :8000
curl -X POST localhost:8000/validate -H 'content-type: application/json' -d '{"conditions": {"T": 150, "tau": 10, "ratio": 2, "cat": 2}}'
curl -X POST localhost:8000/jobs     -H 'content-type: application/json' -d '{"conditions": {"T": 80, "tau": 12, "ratio": 3, "cat": 2}}'
curl -X POST localhost:8000/campaigns -H 'content-type: application/json' -d '{"seed": 7, "decisions": 10}'
curl localhost:8000/campaigns/lt-7-cb67afc3          # status, runs, best in-spec result; docs at /docs
curl -X POST localhost:8000/datasets/features/versions && python scripts/train_from_dataset.py --api http://localhost:8000

npm run stream -- --pace 40                          # campaign -> broker topics, paced like a real rig
python -m labtwin_lake consume-kafka --lake /tmp/lake_k --follow   # run from lakehouse/
KAFKA_BOOTSTRAP=localhost:19092 pytest lakehouse/tests/test_broker.py api/tests/test_stack.py   # 10 tests, incl. crashes
npm run broker:down
```

## Data pipeline

```
 planner ──decision──▶ command ──▶ rig ──telemetry stream──▶ stream processor ──▶ quality gate ──accepted──▶ twin learns ──▶ next decision
    │                    │          │     (T, P, 3 flows,     (validate each      (10 checks)        │
    │                    │          │      IR conversion)      reading, de-spike,       │         quarantined
    │                    │          │                          steady state)            │            │
    ▼                    ▼          ▼                                                   ▼            ▼
                         SQLite provenance store (every hop recorded)                          retried once
```

Each run streams its sensor readings through an event bus with Kafka-style
envelopes (topic, key, offset, event time, ingest time). In the browser demo the
bus is in-process, so the site stays static with no server to run. Outside the
browser, `scripts/stream_to_broker.mjs` publishes the same events to a real
Kafka-compatible broker (see [Streaming through a real broker](#streaming-through-a-real-broker)).

### Provenance schema

| Table | Holds |
|---|---|
| `campaigns` | seed, goal, model and app versions |
| `decisions` | optimizer, reason, conditions, twin parameters, prediction (why this run) |
| `commands` | exact pump flows and temperature sent to the rig |
| `calibration_states` | FTIR method, GC response factors, pump calibration, quality thresholds; content-addressed, so identical setups share one row |
| `runs` | one physical attempt: status (accepted / quarantined), injected fault, rig time |
| `telemetry` | every sensor reading, long format |
| `artifacts`, `run_artifacts` | raw IR spectrum (JCAMP-DX), GC chromatogram (CSV), GC peak table (JSON), keyed by SHA-256 |
| `measurements` | processed numbers plus the hashes of the files they were computed from |
| `quality_checks` | every check's result and detail |
| `pipeline_timings` | per-stage latency for every run |
| `lineage` (view) | the whole chain for one run in one row |

Example queries against `results/labtwin.sqlite`:

```sql
-- Which runs were quarantined, and why?
SELECT r.id, r.injected_fault, q.check_id, q.detail
FROM runs r JOIN quality_checks q ON q.run_id = r.id
WHERE r.status = 'quarantined' AND q.passed = 0;

-- Which raw files produced this measurement?
SELECT run_id, conv_gc, derived_from_json FROM measurements WHERE run_id = 'lt-7-cb67afc3-d006-a2';
```

### Quality gate

| Check | Severity | Catches |
|---|---|---|
| telemetry_valid | fail | missing, non-numeric or out-of-range sensor readings |
| steady_state_reached | fail | IR never settled, so the GC sample would be taken mid-transition |
| flow_matches_command | fail | a pump not delivering what it was told (stall, leak) |
| gc_internal_standard | fail | internal standard missing or mis-dosed, which corrupts every concentration |
| mass_balance | fail | acetyl groups recovered ≠ acetyl fed |
| values_physical | fail | conversions outside 0–100%, negative impurity |
| ir_gc_agreement | warn | inline IR disagrees with GC (IR needs recalibration; GC is the record) |
| ir_fit_residual | warn | absorbance the spectral model can't explain (probe fouling, baseline drift) |
| telemetry_spikes | warn | glitches such as gas bubbles, which are excluded before steady-state detection |
| temperature_stable | warn | heater not holding temperature |

**Thresholds come from data, not guesses.** `npm run baseline` runs 500 clean
experiments and measures how far each metric drifts from noise and pump calibration
bias alone. Every limit sits at least 4 standard deviations beyond that:

| Metric (500 clean runs) | Mean ± SD | Max seen | Limit |
|---|---|---|---|
| Mass balance | +1.3% ± 2.1% | +7.7% | ±10% |
| Worst pump flow deviation | 3.0% ± 0.4% | 4.1% | 5% |
| IR vs GC gap | 0.3 ± 0.3 points | 1.4 points | 3 points |
| IR fit residual | 0.0015 AU | 0.0018 AU | 0.0035 AU |

One run in the demo shows why this matters: with the internal standard missing,
GC still reports a plausible-looking 62.9% conversion. Only the internal-standard
and mass-balance checks reveal that the absolute concentrations are off by
about 34 times, so the run is quarantined instead of silently corrupting the model.

## Lakehouse (`lakehouse/`)

The browser pipeline writes every event to a log (`results/events.jsonl.gz`, 3,752
events for the demo campaign). A Python consumer turns that log into a queryable lake:

```
 event log ──▶ consumer ──▶ bronze/   raw batches, gzip, kept for replay
 (JSON Lines,   (validate     silver/   typed Parquet per topic; telemetry partitioned by event_date
  any topic)     against      quarantine/  every rejected record with its reason and raw text
                 contracts)   gold/     run_summary (one row per run, with lineage hashes), check_stats, daily_quality
                     │
                     └── _state/checkpoint.json  (source position, written atomically after each batch)
```

- **Contracts, not ad hoc checks.** `contracts/events.schema.json` (JSON Schema) defines every topic's envelope and payload; `contracts/channels.json` holds sensor ranges. The browser quality gate imports the same channel file, so the two can't drift apart.
- **Effectively-once.** Delivery is at-least-once; batch files are named by batch number and the checkpoint is replaced atomically after the files are written, so a crash replays a batch onto the same filenames. DuckDB views de-duplicate on natural keys (topic, key, offset) for replays from a fresh lake. Tested by killing the consumer mid-batch and restarting.
- **Streaming mode.** `--follow` tails a growing `.jsonl` file by byte offset, holding back a half-written last line until it is complete. `consume-kafka` reads the same events from broker topics instead; everything downstream is identical.
- **Every record accounted for.** Per topic, `in = silver + quarantined`, checked in tests and recorded in the checkpoint.
- **Gold matches the source of truth.** A test rebuilds the gold run summary and compares it, column by column and hash by hash, to the SQLite provenance store written by the browser pipeline.

**Scale test** (`lakehouse/bench_scale.py`, synthetic campaigns from `scripts/generate_events.mjs`):

| | Result |
|---|---|
| Events (1,006,375 telemetry readings, 3,289 runs at random conditions, 124 campaigns) | 1,029,079 |
| Ingest: validate, bronze + silver Parquet, checkpoint | 14.5 s (about 71,000 events/s, 2 vCPUs, one process) |
| Silver size vs gzip source | 17.1 MB vs 27.1 MB |
| Steady-state lookup for one run | 24 ms |
| Join pump flow vs command over every run | 202 ms |
| One day of telemetry (partition pruning) | 9 ms |

Full table: `results/scale_report.md`.

## Distributed stack

In the browser the closed loop runs in one process. `services/` runs the same loop as
separate programs that share nothing but the broker:

```
 client ──POST /validate, /jobs, /campaigns──▶ API ──(safety envelope: 422, nothing queued)
                                                │ lab.campaign
                                                ▼
          ┌──────── planner (twin + optimizer, safety re-check) ◀── lab.run, rig.raw, rig.chromatogram ──┐
          │ lab.decision, lab.command, lab.run_request                                                    │
          ▼                                                                                               │
      scheduler (one rig, many tenants, round robin) ──rig.dispatch──▶ rig (interlock, plant, devices)    │
                                                                         │ rig.telemetry, rig.spectrum,   │
                                                                         │ rig.chromatogram, rig.device,  │
                                                                         ▼ rig.raw                        │
                                                              quality gate (align streams, 14 checks) ────┘
                                                                         │ artifacts/ by SHA-256
  every service ── lab.state (state machine) ──┐                         │
  all public topics ──▶ lake consumer ──▶ bronze / silver / gold / datasets ──▶ API: lineage, ORD records, history,
                                                                               queue, spectra, quality, datasets
```

**API & validation layer.** Requests are parsed by strict schemas, then checked against `contracts/safety.json` and `contracts/reagents.json` before anything is published:

| Rule | Example refusal |
|---|---|
| Temperature, residence time, ratio, catalyst within limits | `T = 150 degC is outside 20-130 degC` |
| Each pump can deliver its share of the flow | `pump A would need 11.540 mL/min; it can deliver 0.005-10` |
| Predicted pressure (back pressure + laminar pressure drop) under the rated pressure | `predicted 10.20 bar(g) exceeds the rated 10 bar(g)` |
| The stream stays liquid (ethanol vapor pressure ≤ 80% of system pressure) | `ethanol vapor pressure 10.21 bar at 150 degC exceeds 6.33 bar` |
| Reagents compatible with each other | `Glacial acetic acid + Sodium hypochlorite: releases chlorine gas` |
| Reagents compatible with the wetted materials | `Concentrated sulfuric acid attacks wetted PEEK` |
| A validated process model exists for the reagents | `no validated process model for this reagent set` |

`POST /validate` returns the verdict and the margins (predicted pressure, boiling margin, pump flows) without queuing anything. The same rules run in JavaScript in the planner (it never proposes an unsafe run) and in the rig (an interlock that refuses unsafe commands even if they bypass the API). The two implementations are checked against each other on 600 random jobs.

**Orchestration.** The scheduler is the only way onto the rig: it dispatches one run at a time and serves tenants round robin (first come, first served within a tenant), so one tenant's 40-run campaign can't starve another's single job. Each campaign and run follows `contracts/state_machine.json` (run: requested → scheduled → running → measured → accepted / quarantined, or scheduled → rejected by the interlock); every transition is published by the service that owns it, and `GET /runs/{id}/history` checks the recorded path against the contract. `GET /queue` shows what is running and waiting.

**Exactly-once between services.** Each service commits its output messages and the input offsets they used in one Kafka transaction (librdkafka via `@confluentinc/kafka-javascript`), and every reader uses `read_committed`. Services are deterministic: on start, each re-reads its inputs, rebuilding state from messages before its committed offsets with outputs suppressed, then goes live; a restarted instance fences its zombie predecessor through the transactional id. The scheduler makes no decision until its state is fully rebuilt.

**Ingestion.** The rig streams a full FTIR spectrum every quarter tick (`rig.spectrum`) and the GC result separately (`rig.chromatogram`) with the GC's own clock. The gate waits for all four streams of a run in any order, aligns the GC injection with the nearest spectrum using the rig's trigger time (not the GC's clock, whose skew it measures), and adds four warn-level checks that flag sensor and hardware faults without changing what the twin learns from.

**FAIR storage and provenance.**
- `GET /runs/{id}/ord`: the run as an Open Reaction Database-style record (inputs with roles and concentrations, setup, conditions, outcomes, analyses linking to the JCAMP-DX spectrum and GC files by URL and SHA-256, provenance including the quality verdict and lifecycle).
- `POST /datasets/features/versions`: an immutable, content-addressed snapshot of the feature table (only gate-approved runs; columns, units and roles from `contracts/features.json`). A new version is created only when the content changes; the manifest records row count, license, the lake position it was taken from, hashes of every contract and the code revision ([example](results/dataset_manifest_example.json)). Data is served as Parquet, CSV or JSON after re-checking its hash.
- `scripts/train_from_dataset.py` is the offline ML loop: it trains on a pinned version, refuses bytes that don't match the manifest, and writes a model card naming the dataset id and hash. On the 3,100-run feature table from the scale test, a quadratic ridge model predicts GC conversion with 7.0 points leave-one-out error, against 28.3 for predicting the mean ([model card](results/model_card.json)). (The online loop is the twin and optimizers learning from the stream.)

**Same science, proven.** `scripts/reference_run.mjs` runs the single-process pipeline on the same seed; tests compare every run's status, GC conversion, impurity ratio, raw-file hashes and telemetry count. They match exactly, including when the planner, scheduler, gate, rig and lake consumer are each SIGKILLed mid-campaign, and when three tenants' campaigns share the rig.

Results (`scripts/bench_stack.py`, [results/stack_report.md](results/stack_report.md); one 2-vCPU host runs the broker, four services, the lake consumer and the API):

| Campaign | Single process | Distributed (API request → completed in the lake) | Same results |
|---|---|---|---|
| 10 decisions, twin optimizer (12 runs) | 4.2 s | 7.5 s | yes |
| 12 decisions, hybrid (14 runs) | 5.5 s | 9.3 s | yes |
| 20 decisions, Gaussian-process BO (25 runs) | 10.7 s | 18.1 s | yes |

About 0.3 s of overhead per run (four transactional hops, 200 spectra per run, the lake and the API), small next to a real run's 10+ minutes of rig time.

## Streaming through a real broker

```
 LabPipeline ──▶ idempotent producer ──▶ Redpanda (Kafka API) ──▶ lake consumer ──▶ bronze / silver / quarantine ──▶ gold
 (Node)          (kafkajs, acks=all)      8 topics; telemetry      (confluent-kafka,     checkpoint = partition offsets,
                                          in 3 partitions by run    micro-batches)        written after the files
```

- **Topic layout is a contract** (`contracts/topics.json`): one topic per event type, message key = run or decision id, value = the same JSON envelope as one line of the event log, broker append time stamped on every message. Telemetry is partitioned by run, so each run's readings stay in order; a test checks it.
- **The lake owns its offsets.** The consumer assigns partitions at the offsets stored in the lake's checkpoint, which is replaced atomically after a batch's files are written. Offsets are mirrored to the consumer group only so lag shows up in standard tools. That is what makes a crash safe: the uncommitted batch is re-read and rewritten onto the same file names.
- **Micro-batches close on size or time** (2,000 events or 0.2 s), so a slow trickle of telemetry doesn't sit waiting for a full batch.
- **Real-time mode.** The simulator computes a run in milliseconds; `--pace 40` releases each event when its rig time comes round (40 ms per rig minute), the way a physical rig would emit it.

Results (`lakehouse/bench_broker.py`, Redpanda in Docker, 2 vCPUs shared by broker, producer and consumer; full report in [results/broker_report.md](results/broker_report.md)):

| | Result |
|---|---|
| Emitted → queryable in the lake, paced like a rig (14,075 events) | p50 133 ms, p95 190 ms |
| Broker → lake, simulator at full speed | p50 124 ms, p95 182 ms |
| Replay the 1,029,079-event log into the broker | 5.8 s (about 178,000 events/s) |
| Consume it into the lake | 15.9 s (about 65,000 events/s), accounting balanced, 0 duplicates |
| Crash after writing a batch, before committing it | restart caught up in 0.8 s; 3,672 / 3,672 telemetry rows, none lost, none duplicated in the raw files |

Tests against the broker (`lakehouse/tests/test_broker.py`, run in CI with Redpanda in Docker): the campaign read from the broker matches the SQLite provenance store exactly; per-run ordering across partitions; crash and restart; a fresh lake replays to identical gold; and a latency limit of 1 s at p95 while a paced campaign runs.

Caveat: one broker node on one machine. There is no replication, no network between producer, broker and consumer, and no authentication; a production setup would add all three.

## Real data: PRONTO (`lakehouse/pronto_study.py`)

LabTwin's own numbers are simulated, so the pipeline also runs on real plant data:
the PRONTO benchmark (Stief et al., 2019), 1 Hz DeltaV exports from Cranfield
University's multiphase flow rig with logged fault experiments (air blockage, air
leakage, diverted flow). Four days, 17.2 hours, 1,170,675 readings, mapped onto 19
channels by `contracts/pronto_channels.json`.

What came out of it (full write-up: [results/pronto_report.md](results/pronto_report.md)):

- **30 real sensor glitches quarantined** (negative liquid flow on the top separator), each kept with its raw record.
- **Schema drift reported, not hidden:** the June export uses a newer layout and lacks the water tank level tag; the reader says so instead of filling zeros.
- **A bug the simulated data never would have found:** column labels repeat in real exports (`Water In1` is both a flow meter and a controller setpoint), and the first reader silently picked the setpoint. Columns are now matched by DeltaV tag, a duplicate is an error, and a test on real rows guards it.
- **Monitoring that survives setpoint changes.** A PCA monitor trained on a fault-free day raises alarms on 99.9% of a held-out normal day, because it can't tell a new flow setpoint from a fault. A residual monitor that predicts the plant's responses from its commanded inflows cuts false alarms on held-out normal data to 0–4% and catches the severe faults (84–100% of seconds flagged with the air valve closed to 20% or leak valves opened 20–40%), while mild faults and most diverted-flow cases go undetected.

Data: doi:10.5281/zenodo.1341583, CC BY 4.0. The 1.7 GB archive is not in this repo;
`lakehouse/tests/data/pronto/` holds two small unmodified excerpts (360 rows) for CI,
cut by `lakehouse/make_pronto_excerpt.py`.

## Optimizers (`npm run benchmark`)

Every optimizer implements the same interface (`propose({ twin, spec, rng })`), is
picked from a dropdown in the app, and is recorded with its version on every
decision in the provenance store.

| Optimizer | How it chooses the next run |
|---|---|
| Physics twin | fits the kinetic model to the data, then searches near tested conditions (trust region) |
| Gaussian-process BO | no chemistry at all: two GPs (conversion, log impurity) with Matérn 5/2 kernels, then constrained acquisition: P(on target) × P(impurity ok) × throughput gain over the best in-spec run |
| Hybrid | the same BO, but each GP models the physics twin's errors instead of the raw response |
| Random search | random feasible conditions; the baseline everything should beat |

Each optimizer ran on the same 20 hidden plants (same seeds and noise), starting
from the same first run:

| Optimizer | Reached spec by run 8 | Median runs to first in-spec | Median best output, 8 runs | Median best, 16 runs | Worst best, 16 runs |
|---|---|---|---|---|---|
| Hybrid (twin + GP) | 20/20 | 2 | 1,076 mmol/h | **1,270 mmol/h** | **1,042 mmol/h** |
| Physics twin | 20/20 | 2 | 1,019 mmol/h | 1,166 mmol/h | 904 mmol/h |
| Gaussian-process BO | 10/20 | 8.5 | 23 mmol/h | 786 mmol/h | 46 mmol/h |
| Random search | 3/20 | >8 | 0 | 25 mmol/h | 0 |

What this shows:

- **Physics knowledge matters most when runs are scarce.** With no chemistry
  built in, pure GP-BO needs about 8 runs just to find the narrow 60 ± 1.5%
  band, while both physics-based optimizers land there on run 2.
- **The hybrid edges ahead of the plain twin**: higher median output at both
  budgets and a better worst case. Seed by seed it wins on 13 of 20 plants at 8
  runs and 14 of 20 at 16. With 20 seeds that is not yet a statistically clear
  win (sign test p ≈ 0.12), so treat it as promising rather than proven.
- **Caveat:** the simulated plant shares the twin's model structure, which
  flatters the physics-based optimizers. On real chemistry with effects the
  model lacks, the GP's ability to learn those errors should matter more.

Per-run data: `results/optimizer_benchmark_runs.csv`; summary: `results/optimizer_benchmark.json`.

## How we know it works (`npm run verify`)

| Check | Result |
|---|---|
| Equilibrium limit: 1:1 feed with K = 4 can't pass 66.7% | 66.67% |
| Mass conservation over 500 random runs | worst error 1e-15 |
| Integrator vs a 4,000-step reference, 200 runs | < 0.001 points |
| IR quantification recovers true conversion, 300 runs | 0.15 points mean error |
| GC quantification recovers true conversion, 300 runs | 0.27 points mean error |
| Twin predicts conditions it never saw, after 4 runs | error 5.9 → 1.0 points |
| Quality gate on 50 clean runs | 0 false quarantines, 0 false flags |
| Pump stall / missing internal standard (quarantined) | 20/20 each |
| IR drift / gas bubble (flagged) | 20/20 each |
| Lineage complete for every run | 8/8 |
| Raw files re-hash to their stored keys | 24/24 |
| Quarantined data never trains the twin | 6 trained = 6 accepted |
| SQLite file survives export and reload | yes |
| Replay with the same seeds gives byte-identical raw files | 12/12 |
| Normal CDF against tabulated values | error 3e-7 |
| GP on an unseen 4-D test function | hold-out RMSE 0.024 (range ~1.5) |
| GP 95% uncertainty bands | 99% of hold-out points inside (slightly conservative) |
| All four optimizers propose feasible, never-repeated conditions | 4/4 |

These prove the software and data layer are internally correct. They do not
prove the chemistry matches a real lab: kinetic parameters are literature-range
placeholders until calibrated on real measurements.

## Campaign results (`npm run campaign`)

Across 20 seeded campaigns of 8 runs each, the twin reached the 60 ± 1.5% target
in every campaign, in a median of 2 runs. Its median best in-spec output was
1,019 mmol/h of ethyl acetate. An 81-run, 3-level factorial screen on the same
simulated plant topped out at 356 mmol/h and took about 48 rig hours, against 3.3
for the twin. Twin prediction error fell from 12 points before any data to 0.9
after calibration. These are simulated results: the plant shares the twin's
model structure, so real chemistry will be harder.

Median in-process latency from final data to next decision is about 0.4 s, almost
all of it twin recalibration and planning (`results/pipeline_report.md`).

## Code map

```
src/twin/          chemistry (kinetics, plug-flow reactor), instruments (M6, FTIR, GC),
                   SimulatedPlant (hidden truth, faults, telemetry), spectral stream, Twin, planner
src/pipeline/      event bus, stream processor + quality gate, ingestion checks, LabPipeline
src/safety/        the safety envelope (JS side: planner check and rig interlock)
src/orchestration/ campaign and run state machines
src/optimizers/    Gaussian process (Matérn 5/2, ARD, marginal-likelihood fit) and the
                   four optimizers: twin, GP-BO, hybrid, random
src/data/          SQLite schema, provenance store (sql.js), SHA-256 hashing,
                   JCAMP-DX / CSV / ORD-style exporters
src/main.js        UI: 3D rig, charts, results table, lineage viewer, fault injection
blender/           build_rig.py builds the rig from src/rig_layout.json -> public/rig.glb
scripts/           verify, pipeline, baseline, benchmark_optimizers, run_campaign, generate_events,
                   reference_run (single-process reference), train_from_dataset (offline ML loop)
contracts/         event schema, topic layout, safety envelope, reagent registry, state machines,
                   feature data dictionary, LabTwin and PRONTO channel contracts
lakehouse/         Python consumer (bronze/silver/gold Parquet) from a log file or Kafka, DuckDB
                   views, versioned datasets, lifecycle checks, PRONTO study, benchmarks, tests
services/          planner, scheduler, rig and quality-gate services + their transactional runtime
api/               FastAPI app: validation, jobs, campaigns, queue, lineage, history, spectra,
                   ORD records, datasets, verified raw files, quality KPIs
scripts/run_stack.py  starts the services, lake consumer and API, restarting any that die
docker-compose.yml Redpanda broker for the streaming path
```

**Swapping in real hardware:** write a `HardwarePlant` with the same
`run(cond, { faults })` method that sends M6 setpoints over serial, reads the
heater, and returns telemetry plus the instrument exports. The pipeline, quality
gate, provenance store, twin and UI stay as they are.

## Roadmap

- Container images for each service, a multi-node broker with replication and TLS, rate limits and user management
- State snapshots so restarted services don't replay their whole input history
- Schema-validated ORD export (protocol buffers), datasets in object storage with DOIs
- A real instrument driver (M6 pumps over serial) behind the same rig interface
- Operating-point-aware monitoring with dynamics (lagged inputs) and per-fault diagnosis on PRONTO, using the alarm logs too
- Calibration and hold-out validation against published esterification kinetics
- More benchmark seeds, and plants whose chemistry differs from the twin's model, to test whether the hybrid's edge holds

## Deploy

**GitHub Pages (live):** `.github/workflows/ci.yml` runs the JavaScript checks, the build, the Python tests and the broker tests (Redpanda started with Docker Compose) on every push and pull request; on `main` it deploys only if all of them pass.
**Vercel:** import the repo; `vercel.json` sets the Vite build and `dist` output.

Rebuild the 3D model after changing `src/rig_layout.json`:

```bash
blender --background --python blender/build_rig.py -- public/rig.glb
# or: pip install bpy && python blender/build_rig.py public/rig.glb
```

## About the builder

I work across data and software. At RightKlick Consultants I was a recruitment
data analyst: I analyzed 1,000+ hiring records, built Power BI dashboards on
hiring KPIs, and automated data cleaning and recurring reports with Python,
Excel and Power Query, which saved 20–25 hours a week. I've carried that through
to analytics and production software since. This project brings both sides
together: instrument data in, a model that learns from it, and software that
acts on it.

# LabTwin: a simulated self-driving lab with a traceable data pipeline

A digital twin of a closed-loop flow chemistry rig (three VICI M6 pumps, a heated
coil reactor, inline FTIR, at-line GC-FID), plus the data layer an autonomous lab
needs: streamed telemetry, a quality gate that quarantines bad data before the
model learns from it, and full provenance from every AI decision to the raw
instrument files behind each result.

**Live demo:** https://kashishchaudhari.github.io/labtwin/ &nbsp;
[![CI](https://github.com/kashishchaudhari/labtwin/actions/workflows/ci.yml/badge.svg)](https://github.com/kashishchaudhari/labtwin/actions/workflows/ci.yml)

![screenshot](docs/screenshot.png)

- **Design → Build → Test → Learn:** the planner picks conditions, the simulated rig runs them, IR and GC measure the result, the twin recalibrates and picks the next run
- **Provenance:** decision → command → calibration state → telemetry → SHA-256-addressed raw files → measurement → quality checks, in SQLite
- **Quality gate:** 10 checks per run; failures are quarantined and retried, warnings are flagged, and the twin only learns from accepted data
- **Fault injection:** pump stall, IR probe drift, gas bubbles and a missed internal standard, each caught in 20 of 20 tests
- **Four pluggable optimizers**, benchmarked head to head: physics twin, Gaussian-process Bayesian optimization, a hybrid of the two, and random search
- **Standard formats:** IR spectra as JCAMP-DX, campaigns as Open Reaction Database-style JSON, the whole run history as a SQLite file
- **Lakehouse:** every event lands in a bronze/silver/gold Parquet lake through a checkpointed, crash-safe consumer; DuckDB queries it; 1M events ingest in about 14 s on 2 vCPUs
- **Distributed pipeline:** outside the browser, the loop runs as three services (planner, rig, quality gate) that talk only through Kafka topics, with exactly-once transactions; any of them can be killed mid-campaign and the results stay identical to the single-process run
- **HTTP API:** start a campaign, follow it, and pull any run's lineage down to its hash-verified raw instrument files (FastAPI, OpenAPI docs)
- **Real message broker:** the same pipeline streams to Redpanda (Kafka API) through an idempotent producer; the lake consumer resumes from its own checkpoint after a crash with nothing lost or duplicated, and each event lands in the lake about 0.17 s (p95) after it is emitted
- **Shared data contracts:** one JSON contract per source drives both the browser quality gate and the Python consumer
- **Real data:** 1.17M readings from the PRONTO multiphase flow benchmark run through the same pipeline; it quarantines real sensor glitches, reports schema drift, and an operating-point-aware monitor separates faults from setpoint changes
- **CI:** every push runs the 23 JavaScript checks, the build, 20 Python tests (two on real PRONTO rows) and 7 tests against a live Redpanda broker, including killing each service mid-campaign, before deploying
- **3D rig** modeled in Blender, rendered with three.js; static site on GitHub Pages, no backend or API keys

The case study is in [EXPERIMENT.md](EXPERIMENT.md): HCl-catalyzed esterification
driven to a 60% conversion target under an impurity limit.

## Run it

```bash
npm install
npm run dev          # http://localhost:5173
npm run verify       # 23 correctness checks: physics, instruments, quality gate, provenance, replay, GP, optimizers
npm run pipeline     # headless campaign with random faults -> results/labtwin.sqlite + exports
npm run baseline     # 500 clean runs used to set the quality-gate thresholds
npm run benchmark    # 4 optimizers x 20 identical plants, 8- and 16-run budgets
npm run campaign     # 20 seeded campaigns vs an 81-run factorial screen
npm run build        # static site in dist/

pip install -r lakehouse/requirements.txt -r api/requirements.txt
pytest lakehouse/tests api/tests                                         # 20 tests: exactly-once, replay, lineage, PRONTO rows, API
python -m labtwin_lake consume results/events.jsonl.gz --lake /tmp/lake   # run from lakehouse/
python -m labtwin_lake gold --lake /tmp/lake

npm run broker:up                                    # Redpanda via Docker (docker-compose.yml)
python scripts/run_stack.py                          # planner, rig, gate, lake consumer, API on :8000
curl -X POST localhost:8000/campaigns -H 'content-type: application/json' -d '{"seed": 7, "decisions": 10}'
curl localhost:8000/campaigns/lt-7-cb67afc3          # status, runs, best in-spec result; docs at /docs

npm run stream -- --pace 40                          # campaign -> broker topics, paced like a real rig
python -m labtwin_lake consume-kafka --lake /tmp/lake_k --follow   # run from lakehouse/
KAFKA_BOOTSTRAP=localhost:19092 pytest lakehouse/tests/test_broker.py api/tests/test_stack.py   # 7 tests, incl. crashes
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
| Events (1,005,210 telemetry readings, 3,285 runs, 125 days) | 1,027,885 |
| Ingest: validate, bronze + silver Parquet, checkpoint | 13.5 s (about 76,000 events/s, 2 vCPUs, one process) |
| Silver size vs gzip source | 16.8 MB vs 27.0 MB |
| Steady-state lookup for one run | 26 ms |
| Join pump flow vs command over every run | 258 ms |
| One day of telemetry (partition pruning) | 9 ms |

Full table: `results/scale_report.md`.

## Distributed pipeline and API

In the browser the closed loop runs in one process. `services/` runs the same loop as
separate programs that share nothing but the broker:

```
            POST /campaigns                                                      GET /campaigns, /runs/{id}/lineage,
  client ─────────────────▶ API ──lab.campaign──┐                                     /artifacts/{sha}, /quality
                                                 ▼                                          ▲
                     ┌──────────────── planner (twin + optimizer) ◀── lab.run, rig.raw ─┐  │
                     │ lab.decision, lab.command, lab.run_request                         │  │
                     ▼                                                                    │  │
                    rig (plant: pumps, heater, IR, GC) ── rig.telemetry, rig.raw ──▶ quality gate ── artifacts/ (by SHA-256)
                                                                                          │
                       all public topics ──▶ lake consumer ──▶ bronze / silver / gold ──────┘ (API reads the lake)
```

- **Exactly-once between services.** Each service commits its output messages and the input offsets they used in one Kafka transaction (librdkafka via `@confluentinc/kafka-javascript`), and every reader uses `read_committed`, so a crash can't leave half a result behind or publish one twice.
- **State without a database.** The services are deterministic. On start, each re-reads its input topics from the beginning: messages before its committed offsets rebuild its state (the twin, the plant's random streams, half-assembled runs) with outputs suppressed; later messages are processed live. A restarted instance fences its zombie predecessor through the transactional id. (Production would add state snapshots so the replay doesn't grow forever.)
- **Same science, proven.** `scripts/reference_run.mjs` runs the single-process pipeline on the same seed. Tests compare every run's status, GC conversion, impurity ratio, raw-file hashes and telemetry count, and they match exactly, including when each service is SIGKILLed mid-campaign.
- **The API never calls a service.** Writes are events (`lab.campaign`), reads come from the lake. Campaign ids are computed exactly as the JavaScript pipeline computes them (tested), duplicates get 409, invalid requests 422, and raw files are re-hashed before they're served (a tampered file gets 500).

Results (`scripts/bench_stack.py`, [results/stack_report.md](results/stack_report.md); one 2-vCPU host runs the broker, three services, the lake consumer and the API):

| Campaign | Single process | Distributed (API request → completed in the lake) | Same results |
|---|---|---|---|
| 10 decisions, twin optimizer (12 runs) | 3.8 s | 6.1 s | yes |
| 12 decisions, hybrid (14 runs) | 5.6 s | 8.2 s | yes |
| 20 decisions, Gaussian-process BO (25 runs) | 10.1 s | 15.8 s | yes |

About 0.2 s of overhead per run for three transactional hops, the lake and the API, which is negligible next to a real run's 10+ minutes of rig time.

**Crash test** (`api/tests/test_stack.py`, in CI): during a 12-decision campaign the planner, the gate, the rig and the lake consumer are each SIGKILLed and restarted in turn. The campaign finishes with exactly the single-process results and no duplicate rows anywhere in the lake.

Not done yet: the services run as processes (only the broker is in a container), the API has no authentication, and one instance per service is assumed.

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
| Emitted → queryable in the lake, paced like a rig (14,075 events) | p50 127 ms, p95 170 ms |
| Broker → lake, simulator at full speed | p50 108 ms, p95 139 ms |
| Replay the 1,027,885-event log into the broker | 4.9 s (about 211,000 events/s) |
| Consume it into the lake | 14.0 s (about 73,000 events/s), accounting balanced, 0 duplicates |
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
                   SimulatedPlant (hidden truth, faults, telemetry), Twin, planner
src/pipeline/      event bus, stream processor + quality gate, LabPipeline orchestrator
src/optimizers/    Gaussian process (Matérn 5/2, ARD, marginal-likelihood fit) and the
                   four optimizers: twin, GP-BO, hybrid, random
src/data/          SQLite schema, provenance store (sql.js), SHA-256 hashing,
                   JCAMP-DX / CSV / ORD-style exporters
src/main.js        UI: 3D rig, charts, results table, lineage viewer, fault injection
blender/           build_rig.py builds the rig from src/rig_layout.json -> public/rig.glb
scripts/           verify, pipeline, baseline, benchmark_optimizers, run_campaign, generate_events
contracts/         event schema (JSON Schema), broker topic layout, LabTwin and PRONTO channel contracts
lakehouse/         Python consumer (bronze/silver/gold Parquet) from a log file or Kafka, DuckDB
                   views, PRONTO reader and monitors, scale and broker benchmarks, tests
services/          planner, rig and quality-gate services + their transactional runtime
api/               FastAPI app: campaigns, runs, lineage, verified raw files, quality KPIs
scripts/run_stack.py  starts the services, lake consumer and API, restarting any that die
docker-compose.yml Redpanda broker for the streaming path
```

**Swapping in real hardware:** write a `HardwarePlant` with the same
`run(cond, { faults })` method that sends M6 setpoints over serial, reads the
heater, and returns telemetry plus the instrument exports. The pipeline, quality
gate, provenance store, twin and UI stay as they are.

## Roadmap

- Container images for each service, a multi-node broker with replication and TLS, and API authentication
- State snapshots so restarted services don't replay their whole input history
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

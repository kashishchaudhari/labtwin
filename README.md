# LabTwin: a simulated self-driving lab with a traceable data pipeline

A digital twin of a closed-loop flow chemistry rig (three VICI M6 pumps, a heated
coil reactor, inline FTIR, at-line GC-FID), plus the data layer an autonomous lab
needs: streamed telemetry, a quality gate that quarantines bad data before the
model learns from it, and full provenance from every AI decision to the raw
instrument files behind each result.

**Live demo:** https://kashishchaudhari.github.io/labtwin/

![screenshot](docs/screenshot.png)

- **Design → Build → Test → Learn:** the planner picks conditions, the simulated rig runs them, IR and GC measure the result, the twin recalibrates and picks the next run
- **Provenance:** decision → command → calibration state → telemetry → SHA-256-addressed raw files → measurement → quality checks, in SQLite
- **Quality gate:** 10 checks per run; failures are quarantined and retried, warnings are flagged, and the twin only learns from accepted data
- **Fault injection:** pump stall, IR probe drift, gas bubbles and a missed internal standard, each caught in 20 of 20 tests
- **Standard formats:** IR spectra as JCAMP-DX, campaigns as Open Reaction Database-style JSON, the whole run history as a SQLite file
- **3D rig** modeled in Blender, rendered with three.js; static site on GitHub Pages, no backend or API keys

The case study is in [EXPERIMENT.md](EXPERIMENT.md): HCl-catalyzed esterification
driven to a 60% conversion target under an impurity limit.

## Run it

```bash
npm install
npm run dev          # http://localhost:5173
npm run verify       # 16 correctness checks: physics, instruments, quality gate, provenance, replay
npm run pipeline     # headless campaign with random faults -> results/labtwin.sqlite + exports
npm run baseline     # 500 clean runs used to set the quality-gate thresholds
npm run campaign     # 20 seeded campaigns vs an 81-run factorial screen
npm run build        # static site in dist/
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
envelopes (topic, key, offset, event time, ingest time). The bus is in-process
here, so the demo runs as a static site; processors only see the bus interface,
so a real broker can replace it.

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
src/data/          SQLite schema, provenance store (sql.js), SHA-256 hashing,
                   JCAMP-DX / CSV / ORD-style exporters
src/main.js        UI: 3D rig, charts, results table, lineage viewer, fault injection
blender/           build_rig.py builds the rig from src/rig_layout.json -> public/rig.glb
scripts/           verify, pipeline, baseline, run_campaign
```

**Swapping in real hardware:** write a `HardwarePlant` with the same
`run(cond, { faults })` method that sends M6 setpoints over serial, reads the
heater, and returns telemetry plus the instrument exports. The pipeline, quality
gate, provenance store, twin and UI stay as they are.

## Roadmap

- Gaussian-process Bayesian optimization behind the planner interface, benchmarked against the current planner on the same plant
- A real message broker (Kafka or MQTT) in place of the in-process bus, with end-to-end latency measured across the network
- A small API with per-user campaigns, so remote users can submit goals and fetch results
- Calibration and hold-out validation against published esterification kinetics

## Deploy

**GitHub Pages (live):** every push to `main` builds and deploys through `.github/workflows/pages.yml`.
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

# LabTwin: flow esterification digital twin

A digital twin of a self-driving flow chemistry rig: three VICI M6 pumps, a
heated coil reactor, inline FTIR and at-line GC-FID. Give it any experiment and
it simulates the run, shows the 3D rig running, returns the IR spectrum, the GC
chromatogram and the numbers, then uses that data to choose the next experiment.

- **3D rig:** modeled in Blender (`blender/build_rig.py`), exported to GLB, rendered in the browser with three.js
- **Twin:** reaction kinetics + instrument models that re-fit themselves to every measurement
- **Loop:** run → IR/GC → recalibrate → pick next run, until a target is hit and throughput is pushed
- **Deploy:** static Vite app, deploys to Vercel with zero config

**Live demo:** https://kashishchaudhari.github.io/labtwin/

The case study is in [EXPERIMENT.md](EXPERIMENT.md): HCl-catalyzed esterification
driven to a 60% conversion target under an impurity limit.

![screenshot](docs/screenshot.png)

## Run it

```bash
npm install
npm run dev          # http://localhost:5173
npm run campaign     # headless: 20 seeded campaigns + factorial baseline -> results/
npm run verify       # correctness checks (see below)
npm run build        # static site in dist/
```

Rebuild the 3D model after changing `src/rig_layout.json`:

```bash
blender --background --python blender/build_rig.py -- public/rig.glb
# or without the Blender app:  pip install bpy  &&  python blender/build_rig.py public/rig.glb
```

## Deploy

**GitHub Pages (live):** every push to `main` builds and deploys through `.github/workflows/pages.yml`.

**Vercel:** import the repo in Vercel (**Add New → Project**) and deploy. `vercel.json` already sets the Vite build and the `dist` output.

## How it fits together

```
src/rig_layout.json        one layout file, used by Blender AND the web app
blender/build_rig.py       builds pumps, reservoirs, mixer, coil, BPR, FTIR, GC -> public/rig.glb
src/twin/chemistry.js      stocks, pump-flow math, kinetics, plug-flow reactor (RK4)
src/twin/instruments.js    M6 pump error model, FTIR spectrum + CLS quant, GC chromatogram + internal-standard quant
src/twin/plant.js          SimulatedPlant: hidden "true" chemistry + pump/heater errors + noise
src/twin/twin.js           Twin: model + parameters re-fit after every run (Nelder-Mead, with priors)
src/twin/planner.js        picks the next run: on target, in spec, max throughput, inside a trust region
src/twin/campaign.js       one closed-loop step
src/main.js, scene.js      UI, 3D view with animated flow, charts
scripts/run_campaign.mjs   headless benchmark
```

The plant and the twin are deliberately separate. The plant plays the real
rig: the twin never sees its parameters and has to learn them from IR and GC
data, the same way it would on real hardware.

### Swapping in real hardware

Write a `HardwarePlant` with the same `run(cond)` method as `SimulatedPlant`.
It should send the three flow setpoints to the M6 pumps over serial, set the
heater, watch the FTIR export folder until the steady-state rule fires, then read
the GC report. The quant code in `instruments.js` (`irQuant`, `gcQuant`), the twin, the
planner and the UI all stay as they are.

### Swapping in another experiment

Replace `chemistry.js` with the new reaction model (feeds, rate laws, outputs)
and `instruments.js` with the right IR bands and GC peaks. The twin
fits whatever parameters you expose in `Twin.params()`.

## How we know the numbers are right (`npm run verify`)

| Check | What it proves | Result |
|---|---|---|
| Equilibrium limit | 1:1 feed with K = 4 can never pass 66.7% conversion | 66.67% |
| Mass balance | no atoms created or lost, 500 random runs | worst error 1e-15 |
| Integrator accuracy | fast solver matches a 4,000-step reference, 200 runs | < 0.001 points |
| IR quantification | spectrum fitting recovers true conversion, 300 runs | 0.15 points mean error |
| GC quantification | internal-standard method recovers true conversion, 300 runs | 0.27 points mean error |
| Twin learning | after 4 runs, predicts conditions it never saw | 5.9 → 1.0 points error |

These prove the software is internally correct. They do not prove the chemistry matches a real lab: the kinetic parameters are literature-range placeholders until calibrated on real measurements.

## Results (from `npm run campaign`)

Across 20 seeded campaigns of 8 runs each, the twin reached the 60 ± 1.5%
target in every campaign, needing a median of 2 runs to get there. Its median
best in-spec throughput was 1,019 mmol/h EtOAc. An 81-run, 3-level factorial
screen on the same simulated plant topped out at 356 mmol/h and took about
48 rig hours, against 3.3 for the twin. Twin prediction error dropped from
12 points of conversion before any data to 0.9 points after calibration.

These are simulated results. The plant shares the twin's model structure, so
real chemistry will be harder.

## 3-day plan

**Day 1: run it and own it.** Run it locally, read `src/twin/`, deploy to Vercel.
Change the target and budget, then try manual conditions to see where the
twin and the plant disagree.

**Day 2: make it the lab's rig.** Move `rig_layout.json` to match the real bench
and rebuild the GLB. Replace the IR band positions and GC retention times and
response factors with values from the lab's own instruments. Swap the priors
in `PRIOR` for the lab's existing data, then load a past campaign's CSV into
`twin.history` and check the fit.

**Day 3: close the loop on hardware.** Write `HardwarePlant` for one M6 pump and a
reservoir: set a flow, read it back, log it. Run the same UI against it. Demo it:
the twin predicts, the pump runs, the data updates the twin.

## About the builder

I work across data and software. At RightKlick Consultants I was a recruitment
data analyst: I analyzed 1,000+ hiring records, built Power BI dashboards on
hiring KPIs, and automated data cleaning and recurring reports with Python,
Excel and Power Query, which saved 20–25 hours a week. I've carried that through
to analytics and production software since. This project brings both sides
together: instrument data in, a model that learns from it, and software that
acts on it.

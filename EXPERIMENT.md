# Case study: HCl-catalyzed esterification in flow, closed loop to a 60% target

This is the experiment the twin simulates. It mirrors how the lab works: pumps
feed reagents, inline IR and GC report what came out, and the chemist tweaks
the inputs until the product hits a target value. Then the next run is chosen
from that data.

## Chemistry

    CH3COOH + EtOH  <=>  CH3COOEt + H2O        (HCl catalyzed, reversible, K ~ 4)
    HCl + EtOH       ->  EtCl + H2O             (side reaction, fast above ~100 C)

The side reaction is what makes the problem real. Heating harder speeds up the
esterification, but it also burns catalyst into ethyl chloride, a volatile
impurity. So you can't just turn the temperature up.

## Rig

| Unit | What it is | Role |
|---|---|---|
| Pump A (VICI M6) | glacial acetic acid, 17.4 M | substrate |
| Pump B (VICI M6) | absolute ethanol, 17.1 M | reagent, sets EtOH:AcOH ratio |
| Pump C (VICI M6) | 1.25 M HCl in ethanol | catalyst, sets HCl loading independently |
| Cross mixer | PEEK/SS cross | combines the three streams |
| Coil reactor | 10 mL PFA coil, 1/16" ID, on a heated block | residence time = 10 mL / total flow |
| BPR | 100 psi back-pressure regulator | keeps ethanol liquid above 78 C |
| Inline FTIR | ATR flow cell, 1600–1850 cm⁻¹ | AcOH C=O ~1712, EtOAc C=O ~1741, H2O ~1642; tells you when the stream is at steady state |
| At-line GC-FID | 50 µL aliquot into 1.0 mL cold MeCN with 0.050 M chlorobenzene (internal standard) | quantifies EtOAc, AcOH, EtOH, EtCl; this is the number of record |

Three pumps instead of two so ratio and catalyst loading can be changed
independently. With HCl premixed into the ethanol, they'd be locked together.

## What the robot (or chemist) can change

| Variable | Range | How it is set |
|---|---|---|
| Temperature | 30–120 C | heater setpoint |
| Residence time τ | 2–30 min | total flow = 10 mL / τ |
| EtOH : AcOH | 1–5 mol/mol | split between pumps A and B |
| HCl loading | 0.5–5 mol% vs AcOH | pump C flow |

The app converts these four into the three M6 setpoints (see `flowsFromConditions` in `src/twin/chemistry.js`).

## Goal

1. **Hit the target:** acetic acid conversion of 60 ± 1.5% (by GC).
2. **Stay clean:** EtCl / EtOAc ≤ 0.5 mol%.
3. **Then go faster:** among conditions that meet 1 and 2, maximize EtOAc output (mmol/h).

## Run sequence

1. **Exp 1, standard start:** 60 C, τ 10 min, 2:1, 2 mol% HCl.
2. Watch the IR trend. Once ≥ 2 residence times have passed and the last 6 IR
   readings agree within 1.5%, the stream is at steady state, so pull the GC sample.
3. GC gives conversion and EtCl. The twin re-fits its rate constants, activation
   energy, side-reaction rate and heater offset to every run so far.
4. **Exp 2:** the twin searches the four-variable space for conditions it predicts
   will land on target, stay in spec, and give the most throughput. Early on it
   only moves a short distance from tested conditions, since it hasn't earned
   trust yet.
5. Repeat until the run budget is used up. Report the first in-spec run and the best one.

## What the simulation shows (20 seeded campaigns, `npm run campaign`)

| | Twin, closed loop (8 runs) | 3-level full factorial (81 runs) |
|---|---|---|
| Campaigns reaching spec | 20 / 20 | n/a |
| Runs to first in-spec result (median) | 2 | n/a |
| Best in-spec EtOAc output (median) | 1,019 mmol/h | 356 mmol/h |
| Rig time (median) | 3.3 h | 47.9 h |
| Twin error on run 1, before any data | 12 points of conversion | n/a |
| Twin error after calibration | 0.9 points | n/a |

Caveat: the simulated plant uses the same reaction model as the twin, with
different hidden parameters, pump and heater errors, and instrument noise. Real
chemistry will have effects the model doesn't, so expect a real rig to take a
few more runs.

## Safety notes for running it for real

HCl in ethanol is corrosive. Ethyl chloride boils at 12 C and is extremely
flammable, so vent the BPR outlet and collection to the hood. Ethanol above
its boiling point needs the BPR in place before heating. PFA and PEEK wetted
parts are fine with these reagents. Check against your lab's SOPs before running.

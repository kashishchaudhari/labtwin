# PRONTO real-data study

Source: PRONTO heterogeneous benchmark (Stief et al. 2019), doi:10.5281/zenodo.1341583, CC BY 4.0. Four days of 1 Hz DeltaV exports from the Cranfield multiphase flow rig (17.2 hours, 19 contracted channels), labeled with the operation log's fault windows.
Reproduce: download the Zenodo archive, then `python lakehouse/pronto_study.py "<extracted folder>"`.

## What the data platform caught

- **1,170,675 real readings** went through the same contract-checked consumer as LabTwin's simulated stream, in 18.0 s on 2 vCPUs.
- **30 readings quarantined** on `top_sep_liq_flow`, e.g. `top_sep_liq_flow=-0.06821 outside contract range [-0.05, 10]`. A liquid flow below zero is a sensor glitch, not a measurement; it stays out of silver and keeps its raw record.
- **Schema drift:** day 0626 uses a newer 45-column export layout, and `water_tank_level` (tag LI101) is not in it. The reader reports this instead of filling zeros; models use the channels every day has.
- **A mapping bug the real data exposed:** the first reader matched columns by display label. Labels repeat (`Water In1` is both the FT102 flow meter and the PIC102 controller setpoint), so it silently read a setpoint instead of the meter, which even produced a fake "stuck sensor" finding. Columns are now matched by DeltaV tag, a duplicate tag is an error, and `test_columns_are_matched_by_tag_not_by_repeated_label` guards it on real rows.

## Can the stream tell a fault from normal operation?

Three monitors, all fit on fault-free data only, all using the same alarm rule (statistic above its 99th training percentile in 5 of the last 10 s), scored after a 60 s settle at each change.

| Monitor | False alarms on held-out normal data | Fault seconds flagged |
|---|---|---|
| A. PCA (T² + SPE) trained on day 0912 | day 0626: 99.89%; normal windows on fault days: 35.3% | 36.3% |
| B. PCA re-fit each day on an 8–12 min reference window | 100.0% / 100.0% | 97.1–100.0% |
| C. Operating-point-aware residual monitor | 0.0% / 0.0% / 4.3% (0907Test3_90, 0911Test6_0, day_0626) | air blockage 14.7%, air leakage 22.9%, diverted flow 7.8% |

**A and B are useless, and the reason is the useful part.** Day 0912 ran air inflow around a median of 20 sm³/h, the other days around 120; day 0626 was in June, about 6 °C warmer than September. PCA has no idea which variables are commands and which are responses, so a new setpoint looks exactly like a fault. B's high detection numbers mean nothing because it also alarms on 100% of held-out normal data.

**C separates commands from physics.** It predicts the 11 response channels (pressures, levels, valve outputs, separator flows) from the four commanded inflows with ridge regression on quadratic, 30 s-smoothed features, and alarms on what the plant does that the inflows don't explain. False alarms on held-out normal data drop to 0–4%.

Detection by severity (monitor C):

| Condition | Severity (valve %) | Seconds | Flagged |
|---|---|---|---|
| air blockage | 80 | 840 | 0.0% |
| air blockage | 70 | 840 | 0.0% |
| air blockage | 60 | 840 | 0.0% |
| air blockage | 50 | 840 | 0.0% |
| air blockage | 40 | 900 | 0.0% |
| air blockage | 30 | 900 | 3.2% |
| air blockage | 20 | 900 | 87.1% |
| air blockage | 10 | 1,737 | 19.1% |
| air leakage | 5 | 1,260 | 0.0% |
| air leakage | 10 | 2,220 | 0.4% |
| air leakage | 15 | 2,278 | 12.7% |
| air leakage | 20 | 540 | 100.0% |
| air leakage | 25 | 2,100 | 19.1% |
| air leakage | 30 | 420 | 84.5% |
| air leakage | 40 | 360 | 100.0% |
| air leakage | 90 | 1,021 | 37.5% |
| diverted flow | 5 | 420 | 0.0% |
| diverted flow | 10 | 960 | 0.0% |
| diverted flow | 15 | 360 | 0.0% |
| diverted flow | 20 | 900 | 0.0% |
| diverted flow | 30 | 4,440 | 0.0% |
| diverted flow | 40 | 1,080 | 0.0% |
| diverted flow | 45 | 360 | 0.0% |
| diverted flow | 50 | 360 | 0.0% |
| diverted flow | 60 | 4,259 | 23.9% |

## Honest reading

- Monitor C catches severe faults (air blockage with the valve at 20%, leaks at 20%, 30% and 40%) and misses mild ones; diverted flow is invisible until 60%. Detection is not monotone in severity (leak 25% is flagged less than leak 20%), which says operating point matters as much as the fault size.
- Fault windows come from the operation log's start times; the true onset inside a window can lag. The 60 s settle reduces but does not remove that.
- Thresholds are 99th percentiles of the training data, so about 1% raw exceedances on normal data are expected by construction; the 5-of-10 s rule removes most of them.
- This is a monitoring baseline for a data platform, not a state-of-the-art fault classifier. Published PRONTO work fuses the alarm logs and video with the process data; this study uses process data only.

Full numbers: `results/pronto_report.json`.

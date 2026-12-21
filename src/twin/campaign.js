// One closed-loop step: (plan) -> predict -> run on plant -> measure -> recalibrate twin.
import { propose, meetsSpec, START } from './planner.js';

export async function step({ plant, twin, spec, rng, cond = null, optimizer = null, calibrate = true }) {
  let plan;
  if (cond) plan = { cond, reason: 'Manual conditions' };
  else if (!twin.history.length) plan = { cond: { ...START }, reason: 'Starting point (standard first run)' };
  else plan = optimizer ? optimizer.propose({ twin, spec, rng }) : propose(twin, spec, rng);

  const predBefore = twin.predict(plan.cond); // twin's guess BEFORE seeing this run
  const res = await plant.run(plan.cond);
  twin.add(res);
  if (calibrate) twin.calibrate();
  const predAfter = twin.predict(plan.cond);
  const q = res.gc.quant;
  return {
    n: twin.history.length,
    cond: plan.cond,
    reason: plan.reason,
    flows: res.flowsSet,
    predBefore,
    predAfter,
    measured: { X_gc: q.X, X_ir: res.ir.quant.X, etclRatio: q.etclRatio, prod: q.E * res.flowsSet.Q * 60 },
    inSpec: meetsSpec(q, spec),
    raw: res,
    twinParams: twin.describe(),
  };
}

export async function runCampaign({ plant, twin, spec, rng, budget = 8 }) {
  const log = [];
  for (let i = 0; i < budget; i++) log.push(await step({ plant, twin, spec, rng }));
  return log;
}

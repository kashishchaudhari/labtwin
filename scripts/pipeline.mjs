// Headless run of the full data pipeline: a closed-loop campaign with random
// instrument faults, written to a SQLite provenance database plus standard exports.
// Usage: node scripts/pipeline.mjs [decisions=10] [faultRate=0.3] [seed=7]
import { writeFileSync, mkdirSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { campaignToOrdStyle } from '../src/data/exports.js';
import { SimulatedPlant, FAULTS } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';

const decisions = +(process.argv[2] || 10);
const faultRate = +(process.argv[3] ?? 0.3);
const seed = +(process.argv[4] || 7);

const SQL = await initSqlJs();
const store = new ProvenanceStore(SQL);
const pipeline = await new LabPipeline({ plant: new SimulatedPlant(seed), twin: new Twin(), store, rng: mulberry32(11), spec: DEFAULT_SPEC, seed }).init();
const faultRng = mulberry32(seed + 99);
const faultNames = Object.keys(FAULTS);

for (let i = 0; i < decisions; i++) {
  const f = faultRng() < faultRate ? faultNames[Math.floor(faultRng() * faultNames.length)] : null;
  const attempts = await pipeline.step({ faults: f ? { [f]: true } : {} });
  for (const a of attempts) {
    const bad = a.checks.filter((c) => !c.passed).map((c) => c.id);
    console.log(`${a.runId}  ${a.status.padEnd(11)} fault=${(a.fault ?? '-').padEnd(9)} GC ${(a.measured.X_gc * 100).toFixed(1)}%  ${bad.length ? 'flags: ' + bad.join(', ') : ''}`);
  }
}

mkdirSync('results/exports', { recursive: true });
writeFileSync('results/labtwin.sqlite', store.export());
writeFileSync('results/events.jsonl.gz', gzipSync(pipeline.log.toJSONL()));
for (const r of store.all("SELECT ra.run_id, ra.hash FROM run_artifacts ra JOIN runs ru ON ru.id = ra.run_id WHERE ra.kind = 'ir_spectrum' AND ru.status = 'accepted'")) {
  writeFileSync(`results/exports/${r.run_id}.jdx`, store.artifactText(r.hash));
}
const rows = store.all('SELECT * FROM lineage ORDER BY decision_seq, attempt');
writeFileSync('results/campaign.ord-style.json', JSON.stringify(campaignToOrdStyle({ campaign: store.one('SELECT * FROM campaigns'), rows }), null, 2));

const stats = store.stats();
const lat = store.all('SELECT stage, ms FROM pipeline_timings');
const med = (stage) => {
  const v = lat.filter((r) => r.stage === stage).map((r) => r.ms).sort((a, b) => a - b);
  return v.length ? v[Math.floor(v.length / 2)].toFixed(1) : '-';
};
const checkRates = store.all('SELECT check_id, severity, SUM(passed) AS passed, COUNT(*) AS n FROM quality_checks GROUP BY check_id ORDER BY check_id');
const report = `# Pipeline run report

Seed ${seed}, ${decisions} decisions, fault rate ${faultRate}.

| | |
|---|---|
| Runs recorded | ${stats.runs} |
| Accepted | ${stats.accepted} |
| Quarantined | ${stats.quarantined} |
| Telemetry readings | ${stats.telemetry} |
| Raw files (SHA-256) | ${stats.artifacts} |
| Quality checks | ${stats.checks} |

## Quality checks

| Check | Severity | Passed |
|---|---|---|
${checkRates.map((c) => `| ${c.check_id} | ${c.severity} | ${c.passed}/${c.n} |`).join('\n')}

## Median stage latency (in-process, ms)

| Stage | ms |
|---|---|
${['stream', 'persist', 'validate', 'learn', 'decide', 'data_to_decision'].map((s) => `| ${s} | ${med(s)} |`).join('\n')}
`;
writeFileSync('results/pipeline_report.md', report);
console.log(`\nWrote results/labtwin.sqlite, results/events.jsonl.gz (${pipeline.log.count} events), results/exports/*.jdx, results/campaign.ord-style.json, results/pipeline_report.md`);
console.log(stats);

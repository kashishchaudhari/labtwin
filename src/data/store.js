// Provenance store on SQLite (sql.js: WebAssembly SQLite, so the same database
// works in the browser on a static host and in Node for headless pipelines).
import { SCHEMA, SCHEMA_VERSION } from './schema.sql.js';
import { sha256, stableJson } from './hash.js';

const now = () => new Date().toISOString();

export class ProvenanceStore {
  /** @param SQL the initialised sql.js module; @param bytes optional existing database file */
  constructor(SQL, bytes = null) {
    this.db = bytes ? new SQL.Database(bytes) : new SQL.Database();
    if (!bytes) {
      this.db.exec(SCHEMA);
      this.db.run('INSERT INTO meta VALUES (?, ?)', ['schema_version', String(SCHEMA_VERSION)]);
    }
    this.db.exec('PRAGMA foreign_keys = ON;');
  }

  run(sql, params = []) {
    this.db.run(sql, params);
  }

  all(sql, params = []) {
    const st = this.db.prepare(sql);
    st.bind(params);
    const rows = [];
    while (st.step()) rows.push(st.getAsObject());
    st.free();
    return rows;
  }

  one(sql, params = []) {
    return this.all(sql, params)[0] ?? null;
  }

  createCampaign({ id, seed, spec, modelVersion, appVersion }) {
    this.run('INSERT INTO campaigns VALUES (?,?,?,?,?,?,?,?)', [id, now(), seed, spec.target, spec.tol, spec.maxEtCl, modelVersion, appVersion]);
  }

  recordDecision({ id, campaignId, seq, optimizer, reason, cond, twinParams, pred }) {
    this.run('INSERT INTO decisions VALUES (?,?,?,?,?,?,?,?,?,?)', [
      id, campaignId, seq, now(), optimizer, reason, stableJson(cond), stableJson(twinParams), pred.X, pred.etclRatio,
    ]);
  }

  recordCommand({ id, decisionId, flows, T }) {
    this.run('INSERT INTO commands VALUES (?,?,?,?,?,?,?)', [id, decisionId, now(), flows.qA, flows.qB, flows.qC, T]);
  }

  async recordCalibration(body) {
    const json = stableJson(body);
    const id = await sha256(json);
    this.run('INSERT OR IGNORE INTO calibration_states VALUES (?,?)', [id, json]);
    return id;
  }

  startRun({ id, campaignId, decisionId, commandId, calibrationId, attempt, fault, rigMin }) {
    this.run("INSERT INTO runs VALUES (?,?,?,?,?,?,'running',?,?,NULL)", [id, campaignId, decisionId, commandId, calibrationId, attempt, fault, rigMin]);
  }

  insertTelemetry(runId, events) {
    const st = this.db.prepare('INSERT INTO telemetry VALUES (?,?,?,?,?)');
    for (const e of events) st.run([runId, e.seq, e.t, e.channel, e.value]);
    st.free();
  }

  async putArtifact(runId, kind, format, content) {
    const hash = await sha256(content);
    const bytes = new TextEncoder().encode(content);
    this.run('INSERT OR IGNORE INTO artifacts VALUES (?,?,?,?)', [hash, format, bytes.length, bytes]);
    this.run('INSERT INTO run_artifacts VALUES (?,?,?)', [runId, kind, hash]);
    return hash;
  }

  recordMeasurement(runId, m, derivedFrom) {
    this.run('INSERT INTO measurements VALUES (?,?,?,?,?,?,?)', [
      runId, m.X_gc, m.X_ir, m.etclRatio, m.prod, stableJson(m.conc), JSON.stringify(derivedFrom),
    ]);
  }

  recordChecks(runId, checks) {
    for (const c of checks) this.run('INSERT INTO quality_checks VALUES (?,?,?,?,?)', [runId, c.id, c.severity, c.passed ? 1 : 0, c.detail]);
  }

  recordTimings(runId, timings) {
    for (const [stage, ms] of Object.entries(timings)) this.run('INSERT INTO pipeline_timings VALUES (?,?,?)', [runId, stage, ms]);
  }

  finishRun(runId, status, steadyAt) {
    this.run('UPDATE runs SET status = ?, steady_at_min = ? WHERE id = ?', [status, steadyAt, runId]);
  }

  // Everything known about one run, from decision to quality checks
  lineage(runId) {
    const row = this.one('SELECT * FROM lineage WHERE run_id = ?', [runId]);
    if (!row) return null;
    return {
      ...row,
      calibration: JSON.parse(this.one('SELECT body_json FROM calibration_states WHERE id = ?', [row.calibration_id]).body_json),
      artifacts: this.all('SELECT ra.kind, ra.hash, a.format, a.bytes FROM run_artifacts ra JOIN artifacts a ON a.hash = ra.hash WHERE ra.run_id = ? ORDER BY ra.kind', [runId]),
      checks: this.all('SELECT check_id, severity, passed, detail FROM quality_checks WHERE run_id = ? ORDER BY check_id', [runId]),
      telemetry_points: this.one('SELECT COUNT(*) AS n FROM telemetry WHERE run_id = ?', [runId]).n,
    };
  }

  artifactText(hash) {
    const r = this.one('SELECT content FROM artifacts WHERE hash = ?', [hash]);
    return r ? new TextDecoder().decode(r.content) : null;
  }

  // Re-hash every stored artifact and compare with its key
  async verifyArtifactHashes() {
    const rows = this.all('SELECT hash, content FROM artifacts');
    let bad = 0;
    for (const r of rows) if ((await sha256(r.content)) !== r.hash) bad++;
    return { checked: rows.length, mismatched: bad };
  }

  stats() {
    const n = (t) => this.one(`SELECT COUNT(*) AS n FROM ${t}`).n;
    return {
      decisions: n('decisions'),
      runs: n('runs'),
      accepted: this.one("SELECT COUNT(*) AS n FROM runs WHERE status='accepted'").n,
      quarantined: this.one("SELECT COUNT(*) AS n FROM runs WHERE status='quarantined'").n,
      telemetry: n('telemetry'),
      artifacts: n('artifacts'),
      checks: n('quality_checks'),
    };
  }

  export() {
    const bytes = this.db.export(); // sql.js reopens the db on export, which resets pragmas
    this.db.exec('PRAGMA foreign_keys = ON;');
    return bytes;
  }
}

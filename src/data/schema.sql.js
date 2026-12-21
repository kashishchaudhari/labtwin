// Provenance schema: every measurement can be traced back through the chain
//   campaign -> decision (why this run) -> command (what the rig was told)
//            -> calibration state (how the instruments were set up)
//            -> raw artifacts (content-hashed spectra / chromatograms)
//            -> measurements (processed numbers) -> quality checks (was it trusted)
// Kept as a JS string so the same DDL runs in the browser (sql.js) and in Node.

export const SCHEMA_VERSION = 1;

export const SCHEMA = `
PRAGMA foreign_keys = ON;

CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE campaigns (
  id              TEXT PRIMARY KEY,
  created_at      TEXT NOT NULL,
  seed            INTEGER NOT NULL,
  target          REAL NOT NULL,
  tolerance       REAL NOT NULL,
  max_etcl_ratio  REAL NOT NULL,
  model_version   TEXT NOT NULL,
  app_version     TEXT NOT NULL
);

-- Why the run was chosen: optimizer, its inputs and its prediction
CREATE TABLE decisions (
  id                TEXT PRIMARY KEY,
  campaign_id       TEXT NOT NULL REFERENCES campaigns(id),
  seq               INTEGER NOT NULL,
  created_at        TEXT NOT NULL,
  optimizer         TEXT NOT NULL,
  reason            TEXT NOT NULL,
  conditions_json   TEXT NOT NULL,
  twin_params_json  TEXT NOT NULL,
  predicted_conv    REAL NOT NULL,
  predicted_etcl    REAL NOT NULL,
  UNIQUE (campaign_id, seq)
);

-- What the rig was told to do
CREATE TABLE commands (
  id           TEXT PRIMARY KEY,
  decision_id  TEXT NOT NULL REFERENCES decisions(id),
  issued_at    TEXT NOT NULL,
  q_a_ml_min   REAL NOT NULL CHECK (q_a_ml_min >= 0),
  q_b_ml_min   REAL NOT NULL CHECK (q_b_ml_min >= 0),
  q_c_ml_min   REAL NOT NULL CHECK (q_c_ml_min >= 0),
  t_set_c      REAL NOT NULL
);

-- Instrument/pump calibration, content-addressed: identical setups share one row
CREATE TABLE calibration_states (
  id         TEXT PRIMARY KEY,   -- sha256 of body_json
  body_json  TEXT NOT NULL
);

-- One physical attempt. A decision can have several attempts if one is quarantined.
CREATE TABLE runs (
  id              TEXT PRIMARY KEY,
  campaign_id     TEXT NOT NULL REFERENCES campaigns(id),
  decision_id     TEXT NOT NULL REFERENCES decisions(id),
  command_id      TEXT NOT NULL REFERENCES commands(id),
  calibration_id  TEXT NOT NULL REFERENCES calibration_states(id),
  attempt         INTEGER NOT NULL,
  status          TEXT NOT NULL CHECK (status IN ('running','accepted','quarantined')),
  injected_fault  TEXT,
  started_rig_min REAL NOT NULL,
  steady_at_min   REAL,
  UNIQUE (decision_id, attempt)
);

-- Time-series sensor data, long format
CREATE TABLE telemetry (
  run_id   TEXT NOT NULL REFERENCES runs(id),
  seq      INTEGER NOT NULL,
  t_min    REAL NOT NULL,
  channel  TEXT NOT NULL,
  value    REAL NOT NULL,
  PRIMARY KEY (run_id, seq)
);

-- Raw instrument files, content-addressed (sha256 of the bytes)
CREATE TABLE artifacts (
  hash     TEXT PRIMARY KEY,
  format   TEXT NOT NULL,
  bytes    INTEGER NOT NULL,
  content  BLOB NOT NULL
);
CREATE TABLE run_artifacts (
  run_id  TEXT NOT NULL REFERENCES runs(id),
  kind    TEXT NOT NULL,
  hash    TEXT NOT NULL REFERENCES artifacts(hash),
  PRIMARY KEY (run_id, kind)
);

-- Processed numbers, one row per run
CREATE TABLE measurements (
  run_id             TEXT PRIMARY KEY REFERENCES runs(id),
  conv_gc            REAL NOT NULL,
  conv_ir            REAL NOT NULL,
  etcl_ratio         REAL NOT NULL,
  etoac_mmol_h       REAL NOT NULL,
  concentrations_json TEXT NOT NULL,
  derived_from_json  TEXT NOT NULL   -- artifact hashes this row was computed from
);

CREATE TABLE quality_checks (
  run_id    TEXT NOT NULL REFERENCES runs(id),
  check_id  TEXT NOT NULL,
  severity  TEXT NOT NULL CHECK (severity IN ('fail','warn')),
  passed    INTEGER NOT NULL,
  detail    TEXT NOT NULL,
  PRIMARY KEY (run_id, check_id)
);

-- Stage timings for each pipeline step (data-to-decision latency)
CREATE TABLE pipeline_timings (
  run_id  TEXT NOT NULL REFERENCES runs(id),
  stage   TEXT NOT NULL,
  ms      REAL NOT NULL,
  PRIMARY KEY (run_id, stage)
);

-- Full lineage of every measurement in one row
CREATE VIEW lineage AS
SELECT r.id AS run_id, r.campaign_id, d.seq AS decision_seq, r.attempt, r.status, r.injected_fault,
       d.optimizer, d.reason, d.conditions_json, d.predicted_conv,
       c.q_a_ml_min, c.q_b_ml_min, c.q_c_ml_min, c.t_set_c,
       r.calibration_id,
       m.conv_gc, m.conv_ir, m.etcl_ratio, m.etoac_mmol_h, m.derived_from_json
FROM runs r
JOIN decisions d ON d.id = r.decision_id
JOIN commands c ON c.id = r.command_id
LEFT JOIN measurements m ON m.run_id = r.id;
`;

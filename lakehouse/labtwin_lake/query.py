"""DuckDB over the lake: silver views (deduplicated by natural key) and gold tables."""
from __future__ import annotations

from pathlib import Path

import duckdb

SILVER_KEYS = {
    # table: natural key that identifies one real-world event
    "decisions": "decision_id",
    "commands": "command_id",
    "steady": "key",
    "instruments": "key",
    "quality": "key",
    "measurements": "key",
    "runs": "run_id",
    "campaign_requests": "key",
    "campaign_status": "key, status",
    "state_transitions": "key, to_state",
    "device_events": "key, device, t_min, state",
    "spectra": "key, seq",
    "chromatograms": "key",
}


def connect(lake: str | Path, database: str = ":memory:", live_gold: bool = False) -> duckdb.DuckDBPyConnection:
    """Silver views over the lake. live_gold=True also defines the gold tables as views
    computed on the fly (for the API), instead of reading materialized gold files."""
    lake = Path(lake)
    con = duckdb.connect(database)
    tel = lake / "silver" / "telemetry"
    if tel.exists():
        # a replayed line has the same (run_id, seq) and day: keep the first copy only.
        # event_date leads the window key so filters on the day partition push down.
        con.execute(f"""
            CREATE OR REPLACE VIEW telemetry AS
            SELECT * EXCLUDE (rn) FROM (
              SELECT *, row_number() OVER (PARTITION BY event_date, run_id, seq ORDER BY batch, topic_offset) AS rn
              FROM read_parquet('{tel.as_posix()}/*/*.parquet', hive_partitioning = true)
            ) WHERE rn = 1""")
        con.execute(f"CREATE OR REPLACE VIEW telemetry_raw AS SELECT * FROM read_parquet('{tel.as_posix()}/*/*.parquet', hive_partitioning = true)")
    for table, key in SILVER_KEYS.items():
        d = lake / "silver" / table
        if d.exists() and any(d.glob("*.parquet")):
            con.execute(f"""
                CREATE OR REPLACE VIEW {table} AS
                SELECT * EXCLUDE (rn) FROM (
                  SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY batch, topic_offset) AS rn
                  FROM read_parquet('{d.as_posix()}/*.parquet', union_by_name = true)
                ) WHERE rn = 1""")
    q = lake / "quarantine"
    if q.exists() and any(q.glob("*.parquet")):
        con.execute(f"CREATE OR REPLACE VIEW quarantine AS SELECT * FROM read_parquet('{q.as_posix()}/*.parquet')")
    if live_gold:
        have = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
        core = {"runs", "decisions", "commands", "measurements", "quality", "instruments", "steady", "telemetry"}
        for name, sql in GOLD.items():
            needs = {"state_transitions"} if name == "run_lifecycle" else core
            if needs <= have:
                con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")
        return con
    g = lake / "gold"
    if g.exists():
        for f in g.glob("*.parquet"):
            con.execute(f"CREATE OR REPLACE VIEW {f.stem} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    return con


GOLD = {
    # One row per physical run, everything a scientist or a model needs, with lineage.
    "run_summary": """
        WITH ss AS (   -- steady-state window: the last 6 readings of each channel
          SELECT run_id, channel, value FROM (
            SELECT run_id, channel, value, row_number() OVER (PARTITION BY run_id, channel ORDER BY t_min DESC) AS r
            FROM telemetry) WHERE r <= 6
        ),
        piv AS (
          SELECT run_id,
            avg(value) FILTER (WHERE channel = 'T_block_C')     AS t_block_c,
            avg(value) FILTER (WHERE channel = 'P_bar')         AS p_bar,
            avg(value) FILTER (WHERE channel = 'flow_A_mL_min') AS flow_a_ml_min,
            avg(value) FILTER (WHERE channel = 'flow_B_mL_min') AS flow_b_ml_min,
            avg(value) FILTER (WHERE channel = 'flow_C_mL_min') AS flow_c_ml_min,
            avg(value) FILTER (WHERE channel = 'ir_conversion') AS ir_conversion_ss,
            stddev_samp(value) FILTER (WHERE channel = 'ir_conversion') AS ir_conversion_sd
          FROM ss GROUP BY run_id
        ),
        cnt AS (SELECT run_id, count(*) AS telemetry_readings FROM telemetry GROUP BY run_id)
        SELECT r.run_id, r.campaign_id, d.seq AS decision_seq, r.attempt, r.status, r.injected_fault,
               d.optimizer, d.T_C, d.tau_min, d.ratio, d.cat_mol_pct, d.predicted_conversion,
               c.q_a_ml_min, c.q_b_ml_min, c.q_c_ml_min,
               piv.* EXCLUDE (run_id), cnt.telemetry_readings, s.steady_at_min, s.spikes_removed,
               m.conv_gc, m.conv_ir, m.etcl_ratio, m.etoac_mmol_h, m.used_for_learning,
               q.failed_checks, q.failed_fail_level,
               i.ir_sha256, i.gc_sha256, i.peaks_sha256, r.calibration_id, r.event_time
        FROM runs r
        LEFT JOIN decisions d ON d.decision_id = r.decision_id
        LEFT JOIN commands c ON c.decision_id = r.decision_id
        LEFT JOIN measurements m ON m.key = r.run_id
        LEFT JOIN quality q ON q.key = r.run_id
        LEFT JOIN instruments i ON i.key = r.run_id
        LEFT JOIN steady s ON s.key = r.run_id
        LEFT JOIN piv ON piv.run_id = r.run_id
        LEFT JOIN cnt ON cnt.run_id = r.run_id
        ORDER BY r.campaign_id, d.seq, r.attempt""",
    # How often each quality check fires, overall and on clean vs fault-injected runs.
    "check_stats": """
        WITH c AS (
          SELECT q.key AS run_id, r.injected_fault, unnest(from_json(q.checks_json, '[{"id":"VARCHAR","severity":"VARCHAR","passed":"BOOLEAN"}]')) AS ck
          FROM quality q JOIN runs r ON r.run_id = q.key)
        SELECT ck.id AS check_id, ck.severity,
               count(*) AS runs, sum(CASE WHEN NOT ck.passed THEN 1 ELSE 0 END) AS failed,
               sum(CASE WHEN NOT ck.passed AND injected_fault IS NULL THEN 1 ELSE 0 END) AS failed_on_clean_runs,
               sum(CASE WHEN NOT ck.passed AND injected_fault IS NOT NULL THEN 1 ELSE 0 END) AS failed_on_fault_runs
        FROM c GROUP BY ALL ORDER BY check_id""",
    # One row per run with its path through the state machine and the time spent in each step.
    "run_lifecycle": """
        SELECT key AS run_id, any_value(campaign_id) AS campaign_id, any_value(tenant) AS tenant,
               max(at_ms) FILTER (WHERE to_state = 'requested') AS requested_ms,
               max(at_ms) FILTER (WHERE to_state = 'scheduled') AS scheduled_ms,
               max(at_ms) FILTER (WHERE to_state = 'running')   AS running_ms,
               max(at_ms) FILTER (WHERE to_state = 'measured')  AS measured_ms,
               max(at_ms) FILTER (WHERE to_state IN ('accepted', 'quarantined', 'rejected')) AS finished_ms,
               max(to_state) FILTER (WHERE to_state IN ('accepted', 'quarantined', 'rejected')) AS final_state,
               max(queue_wait_ms) AS queue_wait_ms, max(dispatch_seq) AS dispatch_seq,
               string_agg(to_state, ' > ' ORDER BY at_ms, topic_offset) AS path
        FROM state_transitions WHERE entity = 'run' GROUP BY key""",
    # Daily data-quality KPIs for an operations dashboard.
    "daily_quality": """
        SELECT CAST(r.event_time AS DATE) AS day, count(*) AS runs,
               sum(CASE WHEN r.status = 'accepted' THEN 1 ELSE 0 END) AS accepted,
               sum(CASE WHEN r.status = 'quarantined' THEN 1 ELSE 0 END) AS quarantined,
               sum(CASE WHEN r.injected_fault IS NOT NULL THEN 1 ELSE 0 END) AS fault_injected
        FROM runs r GROUP BY ALL ORDER BY day""",
}


def build_gold(lake: str | Path) -> dict[str, int]:
    lake = Path(lake)
    con = connect(lake)
    out = lake / "gold"
    out.mkdir(parents=True, exist_ok=True)
    counts = {}
    have = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
    for name, sql in GOLD.items():
        if name == "run_lifecycle" and "state_transitions" not in have:
            continue  # logs written by the in-browser pipeline have no state events
        tmp = out / f"{name}.parquet.tmp"
        con.execute(f"COPY ({sql}) TO '{tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        tmp.replace(out / f"{name}.parquet")
        counts[name] = con.execute(f"SELECT count(*) FROM read_parquet('{(out / f'{name}.parquet').as_posix()}')").fetchone()[0]
    return counts

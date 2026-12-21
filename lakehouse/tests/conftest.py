import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "lakehouse"))
SAMPLE_LOG = ROOT / "results" / "events.jsonl.gz"
SAMPLE_DB = ROOT / "results" / "labtwin.sqlite"


def assert_gold_matches(lake, db_path, expected_runs=12):
    """Gold run summary in the lake == the browser pipeline's SQLite provenance store."""
    import sqlite3

    import pytest

    from labtwin_lake.query import build_gold, connect

    build_gold(lake)
    gold = {r[0]: r[1:] for r in connect(lake).execute(
        "SELECT run_id, status, conv_gc, etcl_ratio, ir_sha256, gc_sha256, peaks_sha256, telemetry_readings FROM run_summary").fetchall()}
    rows = sqlite3.connect(db_path).execute("""
        SELECT r.id, r.status, m.conv_gc, m.etcl_ratio,
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'ir_spectrum'),
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'gc_chromatogram'),
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'gc_peak_table'),
               (SELECT count(*) FROM telemetry WHERE run_id = r.id)
        FROM runs r JOIN measurements m ON m.run_id = r.id""").fetchall()
    assert len(rows) == len(gold) == expected_runs
    for run_id, status, conv, etcl, ir, gc, pk, n in rows:
        g = gold[run_id]
        assert g[0] == status
        assert g[1] == pytest.approx(conv, abs=1e-12)
        assert g[2] == pytest.approx(etcl, abs=1e-12)
        assert (g[3], g[4], g[5]) == (ir, gc, pk)  # lineage survives the trip into the lake
        assert g[6] == n


def delete_topics(bootstrap, prefix):
    """Tests use their own topic prefix; drop those topics afterwards so the broker's
    partition budget isn't used up by old test runs."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    topics = [t for t in admin.list_topics(timeout=10).topics if t.startswith(prefix)]
    if topics:
        for f in admin.delete_topics(topics).values():
            try:
                f.result()
            except Exception:
                pass

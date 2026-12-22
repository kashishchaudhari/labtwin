"""Stream consumer: event log -> bronze / silver / quarantine, in micro-batches.

Delivery guarantee: at-least-once reading + idempotent writes = effectively-once.
  * every output file of batch N has a fixed name derived from N, so re-processing
    a batch after a crash overwrites the same files instead of adding duplicates
  * the checkpoint (source position + batch counter) is written last, atomically
    (temp file + rename), only after every file of the batch is on disk
  * duplicate events from an at-least-once producer are removed on read by natural
    key (see query.py), so replayed lines never double-count

Layout:
  bronze/events/batch=NNNNNN.jsonl.gz            raw lines exactly as received
  silver/telemetry/event_date=YYYY-MM-DD/...     typed, validated readings (partitioned)
  silver/<table>/part-NNNNNN.parquet             decisions, commands, runs, measurements, ...
  quarantine/part-NNNNNN.parquet                 records that broke the contract, with the reason
  _state/checkpoint.json                         where to resume
"""
from __future__ import annotations

import gzip
import json
import math
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .contracts import channels, event_errors
from .source import LogSource

TELEMETRY = "rig.telemetry"
SIMPLE_TABLES = {
    "lab.decision": "decisions",
    "lab.command": "commands",
    "rig.steady": "steady",
    "rig.instrument": "instruments",
    "lab.quality": "quality",
    "lab.measurement": "measurements",
    "lab.run": "runs",
    "lab.campaign": "campaign_requests",
    "lab.campaign_status": "campaign_status",
    "lab.state": "state_transitions",
    "rig.device": "device_events",
    "rig.spectrum": "spectra",
    "rig.chromatogram": "chromatograms",
}


def campaign_of(key: str) -> str:
    # ids look like lt-<seed>-<spechash>-d001[-a1]
    return key.split("-d")[0] if "-d" in key else key


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def _atomic_parquet(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


@dataclass
class BatchStats:
    batch: int
    lines: int = 0
    by_table: Counter = field(default_factory=Counter)
    quarantined: int = 0
    seconds: float = 0.0
    max_lag_ms: float | None = None  # commit time minus newest produced_at_ms
    committed_at: float | None = None  # wall clock (s) when the checkpoint landed
    broker_ts: list = field(default_factory=list)    # broker append time (ms) per line, Kafka only
    produced_ms: list = field(default_factory=list)  # producer's produced_at_ms per line


class Consumer:
    def __init__(self, lake: str | Path, contract: str = "channels.json"):
        self.lake = Path(lake)
        self.contract = contract
        self.state_path = self.lake / "_state" / "checkpoint.json"
        self.ranges = {k: (c["min"], c["max"]) for k, c in channels(contract).items()}

    # ---------- checkpoint ----------
    def load_state(self, source, initial=0) -> dict:
        if self.state_path.exists():
            st = json.loads(self.state_path.read_text())
            if st["source"] != str(source):
                raise ValueError(f"lake was built from {st['source']}, not {source}")
            return st
        return {"source": str(source), "position": initial, "batches": 0, "lines": 0, "accounting": {}}

    def commit(self, state: dict) -> None:
        _atomic_write_bytes(self.state_path, json.dumps(state, indent=2).encode())

    # ---------- one micro-batch ----------
    def process(self, batch_no: int, lines: list[str]) -> tuple[BatchStats, dict]:
        t0 = time.perf_counter()
        stats = BatchStats(batch=batch_no, lines=len(lines))
        tag = f"{batch_no:06d}"

        # bronze: keep the raw bytes, untouched, for replay and audits
        _atomic_write_bytes(self.lake / "bronze" / "events" / f"batch={tag}.jsonl.gz", gzip.compress(("\n".join(lines) + "\n").encode(), 6))

        tel = {k: [] for k in ("campaign_id", "run_id", "seq", "t_min", "channel", "unit", "value", "event_time", "event_date", "topic_offset", "batch")}
        rows: dict[str, list[dict]] = {t: [] for t in SIMPLE_TABLES.values()}
        quarantine = {k: [] for k in ("batch", "line_in_batch", "topic", "key", "reason", "raw")}
        accounting: Counter = Counter()
        newest_produced = None
        units = {k: c["unit"] for k, c in channels(self.contract).items()}

        def reject(i, topic, key, reason, raw):
            quarantine["batch"].append(batch_no)
            quarantine["line_in_batch"].append(i)
            quarantine["topic"].append(topic)
            quarantine["key"].append(key)
            quarantine["reason"].append(reason)
            quarantine["raw"].append(raw[:500])
            accounting[f"{topic or 'unknown'}:quarantined"] += 1

        for i, raw in enumerate(lines):
            try:
                rec = json.loads(raw)
            except json.JSONDecodeError as e:
                reject(i, None, None, f"unparseable JSON: {e.msg}", raw)
                continue
            if not isinstance(rec, dict):
                reject(i, None, None, "record is not a JSON object", raw)
                continue
            topic, key = rec.get("topic"), rec.get("key")
            accounting[f"{topic}:in"] += 1
            pm = rec.get("produced_at_ms")
            if isinstance(pm, (int, float)):
                newest_produced = pm if newest_produced is None else max(newest_produced, pm)

            if topic == TELEMETRY:
                # hot path: hand-written checks for the high-volume topic
                p = rec.get("payload")
                try:
                    if not isinstance(key, str) or not isinstance(rec.get("offset"), int) or not isinstance(p, dict):
                        raise ValueError("missing key, offset or payload")
                    ch, v, t, seq = p.get("channel"), p.get("value"), p.get("t_min"), p.get("seq")
                    if ch not in self.ranges:
                        raise ValueError(f"unknown channel {ch!r}")
                    if not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v):
                        raise ValueError(f"{ch} value is not a finite number")
                    lo, hi = self.ranges[ch]
                    if not lo <= v <= hi:
                        raise ValueError(f"{ch}={v:.4g} outside contract range [{lo}, {hi}]")
                    if not isinstance(t, (int, float)) or t < 0 or not isinstance(seq, int) or seq < 0:
                        raise ValueError("bad t_min or seq")
                    ts = datetime.fromisoformat(rec["event_time"].replace("Z", "+00:00"))
                except (ValueError, KeyError, TypeError, AttributeError) as e:
                    reject(i, topic, key, str(e), raw)
                    continue
                tel["campaign_id"].append(campaign_of(key))
                tel["run_id"].append(key)
                tel["seq"].append(seq)
                tel["t_min"].append(float(t))
                tel["channel"].append(ch)
                tel["unit"].append(units[ch])
                tel["value"].append(float(v))
                tel["event_time"].append(ts)
                tel["event_date"].append(ts.date().isoformat())
                tel["topic_offset"].append(rec["offset"])
                tel["batch"].append(batch_no)
                accounting[f"{topic}:silver"] += 1
                continue

            if topic not in SIMPLE_TABLES:
                reject(i, topic, key, f"unknown topic {topic!r}", raw)
                continue
            errs = event_errors(rec)
            if errs:
                reject(i, topic, key, "; ".join(errs[:3]), raw)
                continue
            row = {"key": key, "campaign_id": campaign_of(key), "topic_offset": rec["offset"],
                   "event_time": datetime.fromisoformat(rec["event_time"].replace("Z", "+00:00")), "batch": batch_no}
            row.update(flatten(topic, rec["payload"]))
            rows[SIMPLE_TABLES[topic]].append(row)
            accounting[f"{topic}:silver"] += 1

        # silver: telemetry partitioned by day, the rest one file per batch
        if tel["run_id"]:
            table = pa.table({**tel, "event_time": pa.array(tel["event_time"], pa.timestamp("ms", tz="UTC"))})
            for date in sorted(set(tel["event_date"])):
                part = table.filter(pc.equal(table["event_date"], date)).drop(["event_date"])
                _atomic_parquet(part, self.lake / "silver" / "telemetry" / f"event_date={date}" / f"part-{tag}.parquet")
            stats.by_table["telemetry"] = len(tel["run_id"])
        for name, rs in rows.items():
            if rs:
                _atomic_parquet(pa.Table.from_pylist(rs), self.lake / "silver" / name / f"part-{tag}.parquet")
                stats.by_table[name] = len(rs)
        if quarantine["reason"]:
            _atomic_parquet(pa.table(quarantine), self.lake / "quarantine" / f"part-{tag}.parquet")
        stats.quarantined = len(quarantine["reason"])
        stats.seconds = time.perf_counter() - t0
        if newest_produced is not None:
            stats.max_lag_ms = time.time() * 1000 - newest_produced
        return stats, dict(accounting)

    # ---------- run ----------
    def consume(self, source, batch_lines: int = 200_000, max_batches: int | None = None,
                follow: bool = False, poll_s: float = 0.2, idle_exit_s: float = 2.0, on_batch=None) -> list[BatchStats]:
        """source: a path to an event log, or any object with .batches/.identity (e.g. KafkaSource)."""
        src = source if hasattr(source, "batches") else LogSource(Path(source).resolve())
        state = self.load_state(src.identity, src.initial_position)
        crash_at = int(os.environ.get("LABTWIN_CRASH_BEFORE_COMMIT", "0"))  # fault-injection hook for tests
        done: list[BatchStats] = []
        idle_since = time.time()
        while True:
            progressed = False
            for lines, new_pos in src.batches(state["position"], batch_lines):
                batch_no = state["batches"] + 1
                stats, acc = self.process(batch_no, lines)
                if batch_no == crash_at:
                    os._exit(17)  # simulate a crash after the batch files are written, before the checkpoint
                for k, v in acc.items():
                    state["accounting"][k] = state["accounting"].get(k, 0) + v
                state.update(position=new_pos, batches=batch_no, lines=state["lines"] + len(lines))
                self.commit(state)  # last step: the batch now counts as done
                stats.committed_at = time.time()
                stats.broker_ts = list(getattr(src, "last_meta", []) or [])
                stats.produced_ms = produced_at(lines) if on_batch else []
                done.append(stats)
                progressed = True
                if on_batch:
                    on_batch(stats)
                if max_batches and len(done) >= max_batches:
                    return done
            if not follow:
                return done
            if progressed:
                idle_since = time.time()
            elif time.time() - idle_since > idle_exit_s:
                return done
            time.sleep(poll_s)


def produced_at(lines: list[str]) -> list:
    out = []
    for raw in lines:
        try:
            out.append(json.loads(raw).get("produced_at_ms"))
        except (ValueError, AttributeError):
            out.append(None)
    return out


def flatten(topic: str, p: dict) -> dict:
    """Payload -> flat columns for the low-volume tables."""
    if topic == "lab.decision":
        c = p["conditions"]
        return {"decision_id": p["decision_id"], "seq": p["seq"], "optimizer": p["optimizer"], "reason": p["reason"],
                "T_C": c.get("T"), "tau_min": c.get("tau"), "ratio": c.get("ratio"), "cat_mol_pct": c.get("cat"),
                "predicted_conversion": p["predicted_conversion"], "predicted_etcl_ratio": p.get("predicted_etcl_ratio")}
    if topic == "lab.command":
        return {k: p[k] for k in ("command_id", "decision_id", "q_a_ml_min", "q_b_ml_min", "q_c_ml_min", "t_set_c")}
    if topic == "rig.steady":
        return {"steady_at_min": p.get("steady_at_min"), "spikes_removed": p.get("spikes_removed")}
    if topic == "rig.instrument":
        return {k: p[k] for k in ("ir_sha256", "gc_sha256", "peaks_sha256")}
    if topic == "lab.quality":
        failed = [c["id"] for c in p["checks"] if not c["passed"]]
        return {"status": p["status"], "n_checks": len(p["checks"]), "failed_checks": ",".join(failed),
                "failed_fail_level": ",".join(c["id"] for c in p["checks"] if not c["passed"] and c["severity"] == "fail"),
                "checks_json": json.dumps(p["checks"])}
    if topic == "lab.measurement":
        return {"conv_gc": p["conv_gc"], "conv_ir": p["conv_ir"], "etcl_ratio": p["etcl_ratio"], "etoac_mmol_h": p["etoac_mmol_h"],
                "used_for_learning": bool(p.get("used_for_learning")), "derived_from": ",".join(p["derived_from"])}
    if topic == "lab.run":
        return {"run_id": p["run_id"], "decision_id": p["decision_id"], "attempt": p["attempt"], "status": p["status"],
                "injected_fault": p.get("injected_fault"), "steady_at_min": p.get("steady_at_min"), "calibration_id": p.get("calibration_id"),
                "detail": p.get("detail")}
    if topic == "lab.campaign":
        return {**{k: p.get(k) for k in ("seed", "decisions", "fault_rate", "optimizer", "request_id")},
                "kind": p.get("kind") or "campaign", "tenant": p.get("tenant"),
                "conditions_json": json.dumps(p["conditions"]) if p.get("conditions") else None,
                "reagents_json": json.dumps(p["reagents"]) if p.get("reagents") else None}
    if topic == "lab.state":
        return {"entity": p["entity"], "from_state": p["from"], "to_state": p["to"], "tenant": p.get("tenant"),
                "at_ms": float(p["at_ms"]), "reason": p.get("reason"), "attempt": p.get("attempt"),
                "queue_wait_ms": p.get("queue_wait_ms"), "dispatch_seq": p.get("dispatch_seq")}
    if topic == "rig.device":
        sp = p.get("setpoint")
        return {"device": p["device"], "state": p["state"], "setpoint": float(sp) if sp is not None else None,
                "unit": p.get("unit"), "t_min": float(p["t_min"])}
    if topic == "rig.spectrum":
        return {"seq": p["seq"], "t_min": float(p["t_min"]), "absorbance": [float(x) for x in p["absorbance"]]}
    if topic == "rig.chromatogram":
        return {"injected_at_min": float(p["injected_at_min"]), "completed_at_min": float(p["completed_at_min"]),
                "gc_clock_injected_at": p["gc_clock_injected_at"], "conv_gc": p["quant"].get("X"),
                "areas_json": json.dumps(p["areas"]), "trace_points": len(p.get("trace") or [])}
    if topic == "lab.campaign_status":
        return {k: p.get(k) for k in ("status", "decisions_done", "runs", "detail")}
    return {}

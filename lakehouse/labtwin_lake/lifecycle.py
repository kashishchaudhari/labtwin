"""Checks recorded lifecycles against contracts/state_machine.json."""
from __future__ import annotations

import json
from pathlib import Path

SM = json.loads((Path(__file__).resolve().parents[2] / "contracts" / "state_machine.json").read_text())


def check_history(entity: str, transitions: list[tuple[str, str]], require_terminal: bool = True) -> list[str]:
    """transitions: (from, to) in recorded order. Returns problems; empty = legal."""
    sm = SM[entity]
    problems, state = [], sm["initial"]
    for frm, to in transitions:
        if frm != state:
            problems.append(f"expected a transition from {state!r}, got {frm!r} -> {to!r}")
        if to not in sm["transitions"].get(frm, []):
            problems.append(f"illegal transition {frm!r} -> {to!r}")
        state = to
    if require_terminal and state not in sm["terminal"]:
        problems.append(f"ended in non-terminal state {state!r}")
    return problems


def check_lake(con, require_terminal: bool = True) -> dict[str, list[str]]:
    """Every campaign and run history in the lake; {id: problems} for the bad ones."""
    bad = {}
    rows = con.execute("SELECT entity, key, from_state, to_state FROM state_transitions ORDER BY key, at_ms, topic_offset").fetchall()
    hist: dict[tuple[str, str], list] = {}
    for entity, key, frm, to in rows:
        hist.setdefault((entity, key), []).append((frm, to))
    for (entity, key), tr in hist.items():
        p = check_history(entity, tr, require_terminal)
        if p:
            bad[key] = p
    return bad

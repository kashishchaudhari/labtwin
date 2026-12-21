"""Data contracts shared with the JS pipeline (repo-root contracts/ folder)."""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft202012Validator

CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "contracts"


@lru_cache
def channels(contract: str = "channels.json") -> dict:
    """Channel contract: name -> {unit, min, max, ...}. Default: the LabTwin rig."""
    return json.loads((CONTRACTS_DIR / contract).read_text())["channels"]


@lru_cache
def event_validator() -> Draft202012Validator:
    schema = json.loads((CONTRACTS_DIR / "events.schema.json").read_text())
    return Draft202012Validator(schema)


def event_errors(record: dict) -> list[str]:
    """Contract violations for one non-telemetry record (empty list = valid)."""
    return [f"{'/'.join(map(str, e.path)) or 'record'}: {e.message}" for e in event_validator().iter_errors(record)]

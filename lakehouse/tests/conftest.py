import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "lakehouse"))
SAMPLE_LOG = ROOT / "results" / "events.jsonl.gz"
SAMPLE_DB = ROOT / "results" / "labtwin.sqlite"

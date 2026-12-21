"""Readers for the JSON Lines event log, with resumable positions.

Two kinds of source:
  * a plain .jsonl file the producer may still be appending to: position = byte
    offset, so a restarted consumer seeks straight to where it stopped (follow mode)
  * a finished .jsonl.gz file: position = lines already committed (backfill mode)

Only complete lines are returned, so a half-written last line waits for the next poll.
"""
from __future__ import annotations

import gzip
from collections.abc import Iterator
from pathlib import Path


class LogSource:
    initial_position = 0

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.compressed = self.path.suffix == ".gz"
        self.identity = str(self.path)
        self.last_meta: list[int] = []

    def batches(self, position: int, max_lines: int) -> Iterator[tuple[list[str], int]]:
        """Yield (lines, position_after_these_lines) until the source has nothing more."""
        if self.compressed:
            with gzip.open(self.path, "rt", encoding="utf-8") as f:
                for _ in range(position):  # skip what is already committed
                    if not f.readline():
                        return
                pos = position
                while True:
                    lines = []
                    for line in f:
                        lines.append(line.rstrip("\n"))
                        if len(lines) >= max_lines:
                            break
                    if not lines:
                        return
                    pos += len(lines)
                    yield lines, pos
            return

        with open(self.path, "rb") as f:
            f.seek(position)
            pos = position
            while True:
                lines = []
                while len(lines) < max_lines:
                    raw = f.readline()
                    if not raw:
                        break
                    if not raw.endswith(b"\n"):  # producer is mid-write: re-read it next poll
                        f.seek(pos)
                        break
                    pos += len(raw)
                    lines.append(raw.decode("utf-8").rstrip("\n"))
                if not lines:
                    return
                yield lines, pos

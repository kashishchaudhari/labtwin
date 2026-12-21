"""Cut the small real-data excerpts that CI tests run against.

PRONTO heterogeneous benchmark, Stief et al. (2019), J. Process Control 79:41-55,
doi:10.1016/j.jprocont.2019.04.009; data doi:10.5281/zenodo.1341583, CC BY 4.0.
Rows are copied unchanged (header rows included); only the row range is cut.

Usage: python lakehouse/make_pronto_excerpt.py "<extracted 'PRONTO benchmark case study' folder>"
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parent / "tests" / "data" / "pronto"
CUTS = {
    # day 0907, 16:01:00-16:03:59: three real negative liquid-flow readings the contract must quarantine
    "0907_excerpt.csv": ("C1 Air Blockage/Test2/Process Data/0907Testday2.csv", "16:01:00", 240),
    # day 0626, first 2 minutes: the newer 70-column export layout (label 'Water In1' repeats, LI101 absent)
    "0626_excerpt.csv": ("C0 Normal and Slugging conditions/Test11/Process Data/0626Testday5.csv", None, 120),
}


def main(src: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, (rel, at, n) in CUTS.items():
        lines = (Path(src) / rel).read_text(encoding="latin-1").splitlines(keepends=True)
        head, body = lines[:3], lines[3:]
        first = head[0].split(",")
        t0 = datetime.strptime(first[1].strip(), "%m/%d/%Y %H:%M")
        start = 0
        if at:  # move the header's start time so the excerpt's 1 Hz timestamps stay correct
            h, m, sec = map(int, at.split(":"))
            start = int((t0.replace(hour=h, minute=m, second=sec) - t0).total_seconds())
            first[1] = (t0 + timedelta(seconds=start)).strftime("%m/%d/%Y %H:%M")
        head[0] = ",".join(first)
        (OUT / name).write_text("".join(head + body[start:start + n]), encoding="latin-1")
        print(name, n, "rows")


if __name__ == "__main__":
    main(sys.argv[1])

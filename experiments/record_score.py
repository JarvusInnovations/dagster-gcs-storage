"""Append the latest per-suite pytest score to experiments/RESULTS.md.

    uv run pytest -n 8            # writes .pytest-scores.json
    uv run python experiments/record_score.py "after exp 2"
"""

import datetime
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "experiments" / "RESULTS.md"
END = "<!-- scores:end -->"
SUITES = ["TestGCSRunStorage", "TestGCSEventLogStorage", "TestGCSScheduleStorage"]


def main() -> None:
    label = sys.argv[1]
    data = json.loads((ROOT / ".pytest-scores.json").read_text())
    scores = data["scores"]
    cells = []
    for suite in SUITES:
        s = scores.get(suite)
        cells.append(f"{s['passed']} / {s['failed']} / {s['skipped']}" if s else "not run")
    row = f"| {datetime.date.today().isoformat()} | {label} | " + " | ".join(cells) + " |"
    text = RESULTS.read_text()
    RESULTS.write_text(text.replace(END, f"{row}\n{END}"))
    print(row)


if __name__ == "__main__":
    main()

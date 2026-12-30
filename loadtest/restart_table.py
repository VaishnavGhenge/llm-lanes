"""Prints what the restart experiments saw."""

import json
import sys
from pathlib import Path

out, names = Path(sys.argv[1]), sys.argv[2:]
print(f"{'run':16}{'asked':>7}{'answered':>10}{'cut off':>9}{'turned away':>13}{'errors for':>12}")
for name in names:
    metrics = json.loads((out / f"{name}.json").read_text())["metrics"]
    stats = json.loads((out / f"{name}.stats").read_text())
    good, bad = metrics["answered"]["passes"], metrics["answered"]["fails"]
    cut_off = stats["accepted"] - stats["completed"]
    failed = metrics.get("failed_at_ms")
    seconds = (failed["max"] - failed["min"]) / 1000 if failed else 0
    print(
        f"{name:16}{good + bad:>7}{good / (good + bad):>10.1%}{cut_off:>9}"
        f"{bad - cut_off:>13}{seconds:>10.1f} s"
    )

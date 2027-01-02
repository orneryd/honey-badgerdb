import importlib.util
import json
from pathlib import Path
import statistics
import sys
import time

spec = importlib.util.spec_from_file_location("fixture", sys.argv[1])
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)
root = Path(sys.argv[4])


def sample(binary, name, mode, trial):
    primary, standby = fixture.node_set(binary, root / f"{trial}-{mode}-{name}", 2)
    try:
        standby.start(fixture.ha_settings(primary, "standby", mode))
        primary.start(fixture.ha_settings(standby, "primary", mode))
        fixture.wait_for("standby startup", lambda: standby.query("RETURN 1"))
        fixture.wait_for("primary startup", lambda: primary.query("RETURN 1"))
        if name == "native":
            fixture.wait_for("native stage", lambda: fixture.staged(standby.directory / "store" / "ha-native"))
        assert all(node.write_behind_enabled() for node in (primary, standby))
        for seq in range(20):
            primary.write(seq)
        fixture.wait_for("warmup catch-up", lambda: standby.records() == set(range(20)))
        timings = []
        for seq in range(20, 120):
            now = time.perf_counter_ns()
            primary.write(seq)
            timings.append((time.perf_counter_ns() - now) / 1e6)
        fixture.wait_for("validation catch-up", lambda: standby.records() == set(range(120)))
        return dict(mode=mode, trial=trial, variant=name, count=len(timings),
                    median_ms=statistics.median(timings), p95_ms=sorted(timings)[94])
    finally:
        standby.close()
        primary.close()


variants = [("baseline", sys.argv[2]), ("native", sys.argv[3])]
for mode in ("async", "quorum"):
    for trial in range(1, 4):
        for name, binary in variants[::1 if trial % 2 else -1]:
            print(json.dumps(sample(binary, name, mode, trial)), flush=True)

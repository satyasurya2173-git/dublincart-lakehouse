"""Orchestrate bronze -> silver -> gold -> governance check, with timings and a run log."""
import json
import time
from datetime import datetime, timezone

from . import bronze, gold, governance, silver
from .spark import LAKE, TABLE_FORMAT, get_spark

TASKS = [  # (name, function, depends_on)
    ("bronze_ingest", bronze.ingest, []),
    ("silver_build", silver.build, ["bronze_ingest"]),
    ("gold_build", gold.build, ["silver_build"]),
    ("governance_verify", governance.verify_with_audit_log, ["gold_build"]),
]


def run(retries=1):
    spark = get_spark()
    done, log = set(), []
    for name, fn, deps in TASKS:
        assert set(deps) <= done, f"{name} is missing upstream tasks {set(deps) - done}"
        for attempt in range(retries + 1):
            t0 = time.perf_counter()
            try:
                result = fn(spark)
                status = "success"
                break
            except Exception as exc:                      # retry once, then stop the run
                result, status = repr(exc), "failed"
        entry = {"task": name, "status": status, "attempts": attempt + 1,
                 "seconds": round(time.perf_counter() - t0, 2), "result": result,
                 "ts_utc": datetime.now(timezone.utc).isoformat(), "format": TABLE_FORMAT}
        log.append(entry)
        print(f"{name:<18} {status:<8} {entry['seconds']:>6}s  {result}")
        if status != "success":
            break
        done.add(name)
    cov, pairs = governance.coverage()
    print(f"governance coverage: {cov:.0%} of {pairs} role x table pairs have an explicit policy")
    run_log = LAKE / "_runs" / "run_log.jsonl"
    run_log.parent.mkdir(parents=True, exist_ok=True)
    with open(run_log, "a") as f:
        for e in log:
            f.write(json.dumps(e, default=str) + "\n")
    return log


if __name__ == "__main__":
    run()

"""Minimal Spark event-log parser (pure Python, stdlib only).

Aggregates `SparkListenerTaskEnd` events per stage: task count, executor
run time, shuffle read/write bytes and records, input bytes, spill, and
the task-duration distribution (launch->finish). Stage names come from
`SparkListenerStageSubmitted`. Used by the Phase 3 profiling/benchmark
scripts so bottleneck claims rest on the event log, not on wall-clock
impressions.
"""

from __future__ import annotations

import glob
import json
import statistics
from pathlib import Path


def _pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    idx = min(len(values) - 1, max(0, int(q * len(values))))
    return values[idx]


def parse_event_log(log_dir: str | Path) -> dict:
    """Return {"stages": [...], "totals": {...}} for one application log."""
    files = [f for f in glob.glob(str(Path(log_dir) / "*"))
             if not f.endswith(".inprogress")]
    stages: dict[tuple[int, int], dict] = {}
    names: dict[int, str] = {}
    for path in files:
        with open(path, errors="replace") as fh:
            for line in fh:
                if '"SparkListenerTaskEnd"' not in line and \
                   '"SparkListenerStageSubmitted"' not in line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if ev.get("Event") == "SparkListenerStageSubmitted":
                    info = ev.get("Stage Info", {})
                    names[info.get("Stage ID")] = info.get("Stage Name", "")
                    continue
                if ev.get("Event") != "SparkListenerTaskEnd":
                    continue
                sid = ev.get("Stage ID")
                attempt = ev.get("Stage Attempt ID", 0)
                key = (sid, attempt)
                st = stages.setdefault(key, {
                    "stage_id": sid, "attempt": attempt, "tasks": 0,
                    "executor_run_ms": 0, "shuffle_read_bytes": 0,
                    "shuffle_read_records": 0, "shuffle_write_bytes": 0,
                    "shuffle_write_records": 0, "input_bytes": 0,
                    "input_records": 0, "spill_bytes": 0,
                    "durations_ms": [],
                })
                m = ev.get("Task Metrics") or {}
                if not m:
                    continue
                st["tasks"] += 1
                st["executor_run_ms"] += m.get("Executor Run Time", 0)
                sr = m.get("Shuffle Read Metrics", {})
                st["shuffle_read_bytes"] += (sr.get("Remote Bytes Read", 0)
                                              + sr.get("Local Bytes Read", 0))
                st["shuffle_read_records"] += sr.get("Total Records Read", 0)
                sw = m.get("Shuffle Write Metrics", {})
                st["shuffle_write_bytes"] += sw.get("Shuffle Bytes Written", 0)
                st["shuffle_write_records"] += sw.get("Shuffle Records Written", 0)
                inp = m.get("Input Metrics", {})
                st["input_bytes"] += inp.get("Bytes Read", 0)
                st["input_records"] += inp.get("Records Read", 0)
                st["spill_bytes"] += (m.get("Disk Bytes Spilled", 0)
                                      + m.get("Memory Bytes Spilled", 0))
                info = ev.get("Task Info", {})
                if info.get("Finish Time") and info.get("Launch Time"):
                    st["durations_ms"].append(
                        info["Finish Time"] - info["Launch Time"])
    out = []
    for st in stages.values():
        durs = st.pop("durations_ms")
        st["name"] = names.get(st["stage_id"], "")
        st["task_ms_median"] = statistics.median(durs) if durs else 0
        st["task_ms_p95"] = _pct(durs, 0.95)
        st["task_ms_max"] = max(durs) if durs else 0
        st["skew_ratio"] = (st["task_ms_max"] / st["task_ms_median"]
                            if st["task_ms_median"] else 0)
        out.append(st)
    out.sort(key=lambda s: -s["executor_run_ms"])
    totals = {k: sum(s[k] for s in out) for k in
              ("executor_run_ms", "shuffle_read_bytes", "shuffle_write_bytes",
               "input_bytes", "spill_bytes", "tasks")}
    return {"stages": out, "totals": totals}


def stages_in_window(log_dir: str | Path, start_ms: int, end_ms: int) -> dict:
    """Aggregate task metrics for tasks that FINISHED inside a wall window.

    Lets a single long-lived application attribute shuffle/input bytes to
    individual timed query runs (runs are sequential and synchronous, so
    windows do not overlap in practice).
    """
    files = [f for f in glob.glob(str(Path(log_dir) / "*"))
             if not f.endswith(".inprogress")]
    agg = {"tasks": 0, "executor_run_ms": 0, "shuffle_read_bytes": 0,
           "shuffle_write_bytes": 0, "input_bytes": 0, "spill_bytes": 0}
    for path in files:
        with open(path, errors="replace") as fh:
            for line in fh:
                if '"SparkListenerTaskEnd"' not in line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                info = ev.get("Task Info", {})
                fin = info.get("Finish Time", 0)
                if not (start_ms <= fin <= end_ms):
                    continue
                m = ev.get("Task Metrics") or {}
                if not m:
                    continue
                agg["tasks"] += 1
                agg["executor_run_ms"] += m.get("Executor Run Time", 0)
                sr = m.get("Shuffle Read Metrics", {})
                agg["shuffle_read_bytes"] += (sr.get("Remote Bytes Read", 0)
                                               + sr.get("Local Bytes Read", 0))
                sw = m.get("Shuffle Write Metrics", {})
                agg["shuffle_write_bytes"] += sw.get("Shuffle Bytes Written", 0)
                inp = m.get("Input Metrics", {})
                agg["input_bytes"] += inp.get("Bytes Read", 0)
                agg["spill_bytes"] += (m.get("Disk Bytes Spilled", 0)
                                       + m.get("Memory Bytes Spilled", 0))
    return agg

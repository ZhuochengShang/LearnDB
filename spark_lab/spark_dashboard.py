"""Turn a Spark event log into one self-contained HTML dashboard.

Provenance: assistant-written tool (Dec 2026).

    python spark_lab/spark_dashboard.py results/spark_eventlogs/<app-id> [-o results/spark_dashboard.html]

The event log must be uncompressed (spark.eventLog.compress=false). For Spark 4's
rolling "eventlog_v2_*" folders, pass the folder; .zstd parts need `pip install zstandard`.

What it answers
- Which line of my code started which Spark job, and which stages it became
- Which core ran which task, when (timeline per executor core)
- Where the time went in each stage (scheduler delay, deserialize, CPU, waiting, GC)
- Distribution across tasks (duration, records, shuffle read) -> skew, empty partitions
- Failures, retries, spill, shuffle volume, with plain-language findings
"""
import argparse, glob, json, os, re, statistics, sys
from collections import defaultdict


def read_events(path):
    files = sorted(glob.glob(os.path.join(path, "events_*"))) if os.path.isdir(path) else [path]
    for f in files:
        if f.endswith(".zstd"):
            try:
                import zstandard
            except ImportError:
                sys.exit("compressed log: pip install zstandard, or rerun with spark.eventLog.compress=false")
            import io
            fh = io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(open(f, "rb")), encoding="utf-8")
        else:
            fh = open(f, encoding="utf-8")
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)


def short_error(reason):
    desc = reason.get("Description") or reason.get("Reason", "")
    lines = [l.strip() for l in desc.splitlines() if l.strip()]
    for l in reversed(lines):  # python traceback: last "XxxError: msg" line
        if re.match(r"^[A-Za-z_.]+(Error|Exception)\b", l):
            return l[:160]
    return (lines[0] if lines else reason.get("Reason", "failed"))[:160]


def code_site(name):
    m = re.search(r"at (.+?):(\d+)$", name or "")
    if m and not m.group(1).endswith(".java") and not m.group(1).endswith(".scala"):
        return f"{os.path.basename(m.group(1))}:{m.group(2)}"
    return None


def build(path):
    app = {"name": "", "id": "", "start": None, "end": None, "spark": "", "cores": {}}
    jobs, stages, tasks, sql = {}, {}, [], {}
    stage_job = {}
    for e in read_events(path):
        ev = e["Event"]
        if ev == "SparkListenerLogStart":
            app["spark"] = e.get("Spark Version", "")
        elif ev == "SparkListenerApplicationStart":
            app.update(name=e.get("App Name", ""), id=e.get("App ID", ""), start=e["Timestamp"])
        elif ev == "SparkListenerApplicationEnd":
            app["end"] = e["Timestamp"]
        elif ev == "SparkListenerExecutorAdded":
            app["cores"][e["Executor ID"]] = e["Executor Info"]["Total Cores"]
        elif ev == "SparkListenerJobStart":
            p = e.get("Properties") or {}
            jid = e["Job ID"]
            jobs[jid] = {"id": jid, "stages": e["Stage IDs"], "start": e["Submission Time"],
                         "desc": p.get("spark.job.description") or "",
                         "sql": p.get("spark.sql.execution.id"), "end": None, "result": ""}
            for s in e["Stage IDs"]:
                stage_job.setdefault(s, jid)
            for si in e.get("Stage Infos", []):
                stages.setdefault(si["Stage ID"], {"id": si["Stage ID"], "name": si["Stage Name"],
                                                   "tasks": si["Number of Tasks"], "parents": si.get("Parent IDs", []),
                                                   "rdds": [r["Name"] for r in si.get("RDD Info", [])],
                                                   "start": None, "end": None, "skipped": True, "fail": ""})
        elif ev == "SparkListenerJobEnd":
            j = jobs.get(e["Job ID"])
            if j:
                j["end"] = e["Completion Time"]
                j["result"] = e["Job Result"]["Result"]
        elif ev == "SparkListenerStageCompleted":
            si = e["Stage Info"]
            s = stages.setdefault(si["Stage ID"], {"id": si["Stage ID"], "parents": si.get("Parent IDs", [])})
            s.update(name=si["Stage Name"], tasks=si["Number of Tasks"], start=si.get("Submission Time"),
                     end=si.get("Completion Time"), skipped=False, fail=(si.get("Failure Reason") or "")[:200],
                     rdds=[r["Name"] for r in si.get("RDD Info", [])], attempt=si.get("Stage Attempt ID", 0))
        elif ev == "SparkListenerTaskEnd":
            ti, tm = e["Task Info"], e.get("Task Metrics") or {}
            sr, sw = tm.get("Shuffle Read Metrics", {}), tm.get("Shuffle Write Metrics", {})
            im = tm.get("Input Metrics", {})
            dur = ti["Finish Time"] - ti["Launch Time"]
            run, deser = tm.get("Executor Run Time", 0), tm.get("Executor Deserialize Time", 0)
            ser, getres = tm.get("Result Serialization Time", 0), ti.get("Getting Result Time", 0)
            cpu = tm.get("Executor CPU Time", 0) / 1e6
            ok = e["Task End Reason"]["Reason"] == "Success"
            tasks.append({
                "tid": ti["Task ID"], "stage": e["Stage ID"], "part": ti.get("Partition ID", ti["Index"]),
                "attempt": ti["Attempt"], "exec": ti["Executor ID"], "start": ti["Launch Time"],
                "end": ti["Finish Time"], "dur": dur, "ok": ok, "spec": ti.get("Speculative", False),
                "err": "" if ok else short_error(e["Task End Reason"]),
                "run": run, "cpu": round(min(cpu, run), 1), "deser": deser, "gc": tm.get("JVM GC Time", 0),
                "ser": ser, "sched": max(0, dur - run - deser - ser - getres),
                "fetchWait": sr.get("Fetch Wait Time", 0),
                "inRec": im.get("Records Read", 0), "inBytes": im.get("Bytes Read", 0),
                "srRec": sr.get("Total Records Read", 0),
                "srBytes": sr.get("Local Bytes Read", 0) + sr.get("Remote Bytes Read", 0),
                "swBytes": sw.get("Shuffle Bytes Written", 0), "swRec": sw.get("Shuffle Records Written", 0),
                "spillMem": tm.get("Memory Bytes Spilled", 0), "spillDisk": tm.get("Disk Bytes Spilled", 0),
                "peakMem": tm.get("Peak Execution Memory", 0)})
        elif ev.endswith("SparkListenerSQLExecutionStart"):
            sql[e["executionId"]] = {"id": e["executionId"], "desc": e.get("description", ""),
                                     "plan": e.get("physicalPlanDescription", "")}
        elif ev.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            if e["executionId"] in sql:
                sql[e["executionId"]]["plan"] = e.get("physicalPlanDescription", sql[e["executionId"]]["plan"])

    # lanes: pack each executor's tasks onto its cores, like the Spark UI timeline
    tasks.sort(key=lambda t: (t["start"], t["tid"]))
    lanes_free = defaultdict(list)
    for t in tasks:
        free = lanes_free[t["exec"]]
        lane = next((i for i, f in enumerate(free) if f <= t["start"]), None)
        if lane is None and len(free) < max(1, app["cores"].get(t["exec"], 1)):
            lane = len(free); free.append(0)
        elif lane is None:
            # the finish event lags the next launch by a few ms; reuse the core that frees first
            lane = min(range(len(free)), key=lambda i: free[i])
        free[lane] = t["end"]
        t["lane"] = lane

    # stage label: the job description (from sc.setJobDescription) and the code line
    for sid, s in stages.items():
        j = jobs.get(stage_job.get(sid))
        s["job"] = j["id"] if j else None
        s["label"] = (j["desc"] if j and j["desc"] else "") or s.get("name", "")
        s["site"] = code_site(s.get("name", "")) or ""
    # fill code site for stages without one from sibling stages of the same label
    site_by_label = {}
    for s in stages.values():
        if s["site"]:
            site_by_label.setdefault(s["label"], s["site"])
    for s in stages.values():
        s["site"] = s["site"] or site_by_label.get(s["label"], "")

    by_stage = defaultdict(list)
    for t in tasks:
        by_stage[t["stage"]].append(t)
    for sid, s in stages.items():
        ts = by_stage.get(sid, [])
        s["ran"] = len(ts)
        s["failed"] = sum(not t["ok"] for t in ts)
        for k in ("inRec", "inBytes", "srBytes", "swBytes", "spillDisk", "spillMem"):
            s[k] = sum(t[k] for t in ts)
        s["kind"] = ("shuffle write" if s["swBytes"] else "result") + (" · reads shuffle" if s["srBytes"] else "") + \
                    (" · reads files" if s["inBytes"] else "")

    start = app["start"] or min((t["start"] for t in tasks), default=0)
    end = app["end"] or max((t["end"] for t in tasks), default=start)
    findings = analyze(app, stages, by_stage, start, end)
    return {"app": app, "jobs": sorted(jobs.values(), key=lambda j: j["id"]),
            "stages": sorted(stages.values(), key=lambda s: s["id"]), "tasks": tasks,
            "sql": sorted(sql.values(), key=lambda s: s["id"]), "start": start, "end": end,
            "findings": findings}


def mb(b):
    return f"{b / 1e6:.1f} MB"


def analyze(app, stages, by_stage, start, end):
    out = []  # (level, stage_id or None, title, text)
    cores = sum(app["cores"].values()) or 1
    busy = sum(t["dur"] for ts in by_stage.values() for t in ts)
    wall = max(1, end - start)
    util = busy / (cores * wall)
    out.append(("info" if util > 0.5 else "warn", None, f"Cores busy {util:.0%} of the time",
                f"{cores} cores × {wall/1000:.1f} s wall time, tasks ran {busy/1000:.1f} s in total. "
                "Low numbers mean driver-side work, tiny jobs, or too few tasks to fill the cores."))
    for sid, ts in sorted(by_stage.items()):
        s = stages.get(sid, {})
        name = f"Stage {sid} ({s.get('label','')[:60]})"
        fails = [t for t in ts if not t["ok"]]
        for t in fails:
            retry = next((r for r in ts if r["part"] == t["part"] and r["attempt"] > t["attempt"] and r["ok"]), None)
            out.append(("bad", sid, f"{name}: task for partition {t['part']} failed (attempt {t['attempt']})",
                        f"{t['err']}. " + (f"Retried as attempt {retry['attempt']} and succeeded; the result is "
                                          "unaffected, but any side effect of the failed attempt stays."
                                          if retry else "No successful retry found.")))
        ok = [t for t in ts if t["ok"]]
        if s.get("inBytes"):
            empty = [t for t in ok if t["inRec"] == 0 and t["srRec"] == 0]
            if len(ok) >= 3 and len(empty) >= len(ok) / 3:
                out.append(("warn", sid, f"{name}: {len(empty)} of {len(ok)} scan tasks read 0 rows",
                            "Splits are byte ranges, but rows live in Parquet row groups; a split with no row-group "
                            "start reads nothing. Fewer, larger splits (maxPartitionBytes) or more row groups fix it."))
        if len(ok) >= 4:
            durs = sorted(t["dur"] for t in ok)
            med = statistics.median(durs)
            recs = sorted(t["inRec"] + t["srRec"] for t in ok)
            rmed = statistics.median(recs)
            if med > 0 and durs[-1] >= 3 * med and durs[-1] > 200:
                out.append(("warn", sid, f"{name}: slowest task {durs[-1]} ms vs median {med:.0f} ms",
                            "A straggler holds the whole stage. Check the record histogram: if one task also has "
                            "many more records, it's data skew (salting, AQE skew join)."))
            if rmed > 0 and recs[-1] >= 3 * rmed and recs[-1] >= 10000:
                out.append(("warn", sid, f"{name}: skew, max {recs[-1]:,} records vs median {rmed:,.0f}",
                            "One key or partition holds far more rows. AQE skew join splits it; for GROUP BY, "
                            "salt the key or pre-aggregate."))
        if s.get("spillDisk"):
            out.append(("warn", sid, f"{name}: spilled {mb(s['spillDisk'])} to disk",
                        f"({mb(s['spillMem'])} in memory form.) Execution memory ran out: give tasks more memory, "
                        "use more shuffle partitions so each is smaller, or reduce rows/columns earlier."))
        if ok:
            tot = sum(t["dur"] for t in ok) or 1
            sched = sum(t["sched"] + t["deser"] for t in ok) / tot
            gc = sum(t["gc"] for t in ok) / max(1, sum(t["run"] for t in ok))
            if sched > 0.4 and len(ok) >= 4:
                out.append(("info", sid, f"{name}: {sched:.0%} of task time is overhead",
                            "Scheduler delay + deserialization dominate: tasks are too small. Fewer, larger tasks help."))
            if gc > 0.1 and sum(t["run"] for t in ok) > 300:
                out.append(("warn", sid, f"{name}: GC is {gc:.0%} of run time", "Memory pressure on the JVM heap."))
    return [dict(level=l, stage=s, title=t, text=x) for l, s, t, x in out]


TEMPLATE = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard_template.html"), encoding="utf-8").read()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("eventlog")
    ap.add_argument("-o", "--out", default="results/spark_dashboard.html")
    a = ap.parse_args()
    data = build(a.eventlog)
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as f:
        f.write(TEMPLATE.replace("/*__DATA__*/null", payload))
    print(f"{len(data['jobs'])} jobs, {len(data['stages'])} stages, {len(data['tasks'])} tasks, "
          f"{len(data['findings'])} findings -> {a.out}")

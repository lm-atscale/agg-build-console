"""Prior-run report: one record per build batch, merged by batch id from
  1. console runs        runs/<name>/run_*.json, scheduler builds runs/<name>/auto_*.json, and statements fetched later
                         runs/<name>/stmts_<batch>.json
  2. the engine itself   GET /v1/aggregates/instances: per-aggregate start, end, rows, status for every batch
Then alerts per run against the thresholds in ALERTS.
"""
import glob
import json
import os
import re
import statistics
from collections import defaultdict
from datetime import date, datetime, timezone

from engine import FAILED, parse_ts

HERE = os.path.dirname(os.path.abspath(__file__))
WRITE_TYPES = ("INSERT", "DELETE", "MERGE", "UPDATE", "CREATE_TABLE_AS_SELECT")
ALERTS = {"slow_factor": 2.0, "gb_factor": 2.0, "window_days": 3, "min_history": 3}
# Estimated compute per build. Snowflake bills a running warehouse per second at a fixed rate per size
# (standard warehouses, docs.snowflake.com "Warehouse considerations"), so the estimate is the wall time each warehouse
# cluster spent executing this batch's write statements ([end - execution_time, end], overlaps merged) times that rate.
# "if resumed" applies the 60 s minimum per warehouse cluster, the ceiling when the build woke a suspended warehouse. Not the bill: it leaves out idle
# time before auto-suspend, the 60 s minimum after a resume, and other work sharing the warehouse at the same time.
# Billed credits need ACCOUNT_USAGE, which an AtScale service role usually cannot read.
CREDITS_PER_HOUR = {"X-Small": 1, "Small": 2, "Medium": 4, "Large": 8, "X-Large": 16, "2X-Large": 32, "3X-Large": 64,
                    "4X-Large": 128, "5X-Large": 256, "6X-Large": 512}
COST = {"price": None, "currency": ""}   # set by console.py --credit-price / --currency


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _day(s):
    try:
        return date.fromisoformat(str(s)[:10])
    except ValueError:
        return None


def _utc(s):
    try:
        return datetime.fromisoformat(str(s)).replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return None


def estimate_compute(dml):
    """Busy seconds per warehouse cluster (overlapping statements merged) and estimated credits. None if no exact times."""
    by = defaultdict(list)
    size = {}
    for x in dml:
        a, b = _utc(x.get("start_utc")), _utc(x.get("end_utc"))
        if a is None or b is None:
            return None
        if _f(x.get("exec_s")) is not None:
            a = max(a, b - _f(x["exec_s"]))   # warehouse time only: compile runs in cloud services, queueing is not billed
        k = (x.get("wh"), x.get("cluster") or 1)
        by[k].append((a, b))
        size[x.get("wh")] = (x.get("wh_size"), x.get("wh_type"))
    whs, total, unknown = {}, 0.0, []
    for (wh, cl), iv in by.items():
        iv.sort()
        busy, cs, ce = 0.0, None, None
        for a, b in iv:
            if ce is None or a > ce:
                busy += (ce - cs) if ce is not None else 0
                cs, ce = a, b
            else:
                ce = max(ce, b)
        busy += (ce - cs) if ce is not None else 0
        sz, ty = size.get(wh) or (None, None)
        rate = CREDITS_PER_HOUR.get(sz) if (ty or "STANDARD") == "STANDARD" else None
        w = whs.setdefault(wh, {"size": sz, "type": ty, "credits_per_hour": rate, "busy_s": 0.0, "credits": 0.0, "clusters": 0})
        w["busy_s"] += busy
        w["clusters"] += 1
        if rate is None:
            unknown.append(wh)
        else:
            w["credits"] += busy / 3600 * rate
            total += busy / 3600 * rate
            w["credits_if_resumed"] = w.get("credits_if_resumed", 0.0) + max(busy, 60.0) / 3600 * rate
    for w in whs.values():
        w["busy_s"], w["credits"] = round(w["busy_s"], 1), round(w["credits"], 4)
        if "credits_if_resumed" in w:
            w["credits_if_resumed"] = round(w["credits_if_resumed"], 4)
    hi = sum(w.get("credits_if_resumed", 0) for w in whs.values())
    out = {"credits": round(total, 4), "credits_if_resumed": round(hi, 4), "warehouses": whs, "unknown_rate": sorted(set(unknown)),
           "cloud_services_credits": round(sum(_f(x.get("cs_credits")) or 0 for x in dml), 5),
           "price": COST["price"], "currency": COST["currency"]}
    out["cost"] = round(total * COST["price"], 2) if COST["price"] else None
    out["cost_if_resumed"] = round(hi * COST["price"], 2) if COST["price"] else None
    return out


def summarize_statements(stm, spill_by_qid=None, start_day=None):
    spill_by_qid = spill_by_qid or {}
    dml = [x for x in stm or [] if x.get("type") in WRITE_TYPES]
    dels = [x for x in dml if x.get("type") == "DELETE" and x.get("days")]
    from_day = min((min(x["days"].split(",")) for x in dels), default=None)
    unbounded = [x.get("agg") for x in dml if not x.get("days")]
    sp = [spill_by_qid[x["qid"]] for x in dml if x.get("qid") in spill_by_qid]
    out = {
        "n": len(dml), "secs": round(sum(_f(x.get("secs")) or 0 for x in dml)), "gb": round(sum(_f(x.get("gb")) or 0 for x in dml), 1),
        "rows": sum(int(x.get("rows") or 0) for x in dml if x.get("type") != "DELETE"),
        "from_day": from_day, "unbounded": unbounded,
        "spill_local_gb": round(sum(_f(s.get("spill_local_gb")) or 0 for s in sp), 2) if sp else None,
        "spill_remote_gb": round(sum(_f(s.get("spill_remote_gb")) or 0 for s in sp), 2) if sp else None,
        "spill_matched": len(sp),
        "exec_s": round(sum(_f(x.get("exec_s")) or 0 for x in dml), 1) if dml and "exec_s" in dml[0] else None,
        "queued_s": round(sum(_f(x.get("queued_s")) or 0 for x in dml), 1) if dml and "queued_s" in dml[0] else None,
        "compile_s": round(sum(_f(x.get("compile_s")) or 0 for x in dml), 1) if dml and "compile_s" in dml[0] else None,
        "blocked_s": round(sum(_f(x.get("blocked_s")) or 0 for x in dml), 1) if dml and "blocked_s" in dml[0] else None,
        "retry_s": round(sum(_f(x.get("retry_s")) or 0 for x in dml), 1) if dml and "retry_s" in dml[0] else None,
        "failed_statements": [x.get("agg") for x in dml if x.get("status") not in (None, "SUCCESS")],
        "estimate": estimate_compute(dml) if dml else None,
        "list": [{k: x.get(k) for k in ("st", "type", "agg", "secs", "exec_s", "queued_s", "gb", "rows", "days", "wh", "wh_size", "qid", "status")} for x in dml],
    }
    if from_day and start_day:
        out["days_rewritten"] = (start_day - _day(from_day)).days + 1
    return out


def load_spill():
    """Spill per statement is not in INFORMATION_SCHEMA; kept as a hook for a reader that has ACCOUNT_USAGE."""
    return {}


def _sums_from_compare(lines):
    out = {}
    for l in lines or []:
        m = re.match(r"^(\S+)\s+(PASS|FAIL)\b", l)
        if m:
            out[m.group(1)] = m.group(2)
    return out


def engine_batches(instances):
    by = defaultdict(list)
    for i in instances:
        if i.get("batch"):
            by[i["batch"]].append(i)
    out = {}
    for b, xs in by.items():
        st = [parse_ts(x["start"]) for x in xs if x.get("start")]
        en = [parse_ts(x["end"]) for x in xs if x.get("end")]
        s0, e1 = (min(st) if st else None), (max(en) if en else None)
        aggs = sorted(({"label": x["label"], "status": x["status"], "start": x["start"], "end": x["end"], "rows": x["rows"],
                        "build_ms": x["build_ms"]} for x in xs), key=lambda a: a["start"] or "~")
        out[b] = {"start": s0.isoformat() if s0 else None, "end": e1.isoformat() if e1 else None,
                  "engine_wall_s": round((e1 - s0).total_seconds()) if s0 and e1 else None, "aggregates": aggs,
                  "failed_aggs": [a["label"] for a in aggs if a["status"] in FAILED]}
    return out


def build(target, runs_dir, instances=None, include_engine_only=True):
    spill = load_spill()
    recs, dry = {}, 0
    n_console = n_auto = 0
    files = [(f, False) for f in glob.glob(os.path.join(runs_dir, "run_*.json"))] + \
            [(f, True) for f in glob.glob(os.path.join(runs_dir, "auto_*.json"))]   # auto_*: autorefresh.py builds
    for f, is_auto in sorted(files, key=lambda x: os.path.basename(x[0]).split("_", 1)[1]):
        try:
            d = json.load(open(f, encoding="utf-8"))
        except (OSError, ValueError):
            continue
        b = d.get("batch") or os.path.basename(f)
        if is_auto:
            n_auto += 1
            src, no = "auto run %d" % n_auto, {"auto_no": n_auto}
        else:
            n_console += 1
            src, no = "console run %d" % n_console, {"console_no": n_console}
        r = recs.get(b) or dict({"batch": d.get("batch"), "source": src, "failed": [],
                                 "sums": {"pass": None, "checks": {}, "lines": []}, "queries": [], "statements": None}, **no)
        if is_auto:
            r.update({"auto": True, "decision": d.get("decision"), "load": d.get("load"), "load_to_fresh_s": d.get("load_to_fresh_s"),
                      "sums_result": d.get("sums_result")})
            if d.get("failed"):
                r["failed"] = d["failed"]
        w = (d.get("preflight") or {}).get("window") or {}
        if r.get("lines_loaded") is None and w:   # lines in the rewrite window at the pre-build check (includes the 1 h grace)
            r.update({"lines_loaded": w.get("lines"), "late_lines": w.get("late_lines"), "expect_from": w.get("from"), "lines_from_window": True})
        r.update({"console_run": os.path.basename(f), "latest_load": r.get("latest_load") or d.get("latest_load_at_trigger"),
                  "preflight": d.get("preflight"), "wall_s": r.get("wall_s") or d.get("wall_s"), "outcome": d.get("outcome")})
        if d.get("sums"):
            r["sums"] = d["sums"]
        if r["source"].startswith(("console", "auto")) and d.get("triggered_utc"):
            r["start"] = d["triggered_utc"]
        recs[b] = r
    for f in glob.glob(os.path.join(runs_dir, "stmts_*.json")):
        b = os.path.basename(f)[6:-5]
        cur = (recs.get(b) or {}).get("statements") or {}
        if b in recs and (not cur.get("list") or not cur.get("estimate")):  # a later fetch with exact times wins
            st = parse_ts(recs[b].get("start"))
            try:
                recs[b]["statements"] = summarize_statements(json.load(open(f, encoding="utf-8")), spill, st.date() if st else None)
                recs[b]["days_rewritten"] = recs[b]["statements"].get("days_rewritten")
            except (OSError, ValueError):
                pass
    eng = engine_batches(instances or [])
    for b, e in eng.items():
        if b in recs:
            recs[b]["engine"] = e
        elif include_engine_only:
            recs[b] = {"batch": b, "source": "engine batch", "start": e["start"], "failed": [], "engine": e,
                       "sums": {"pass": None, "checks": {}, "lines": []}, "queries": [], "statements": None}
    for b, r in recs.items():
        e = r.get("engine") or {}
        r["duration_s"] = e.get("engine_wall_s") or r.get("wall_s")
        if not r.get("start"):
            r["start"] = e.get("start")
        if r.get("days_rewritten") is None and (r.get("statements") or {}).get("from_day") and r.get("start"):
            r["days_rewritten"] = (parse_ts(r["start"]).date() - _day(r["statements"]["from_day"])).days + 1
        r["failed"] = sorted(set(r.get("failed") or []) | set(e.get("failed_aggs") or []))
    runs = sorted(recs.values(), key=lambda r: r.get("start") or "")
    attach_checks(runs, runs_dir)
    add_alerts(runs)
    return {"runs": runs, "dry_runs_skipped": dry, "alerts_config": ALERTS, "runs_dir": runs_dir}


def attach_checks(runs, runs_dir):
    """A console sums check (runs/<target>/checks_*.json) belongs to the newest run that started before it.
    It becomes the run's sums result when the run has none of its own (console runs); otherwise it is listed as a later check."""
    starts = [(parse_ts(r.get("start")), r) for r in runs if r.get("start") and r.get("source") != "engine batch"]
    for f in sorted(glob.glob(os.path.join(runs_dir, "checks_*.json"))):
        try:
            c = json.load(open(f, encoding="utf-8"))
        except (OSError, ValueError):
            continue
        t = parse_ts(c.get("checked_utc"))
        prior = [x for x in starts if t and x[0] and x[0] <= t]
        if not prior:
            continue
        r = max(prior, key=lambda x: x[0])[1]
        checks = _sums_from_compare(c.get("lines"))
        res = {"pass": bool(checks) and all(v == "PASS" for v in checks.values()) and c.get("exit") == 0, "checks": checks,
               "lines": c.get("lines") or [], "file": os.path.basename(f), "checked_utc": c.get("checked_utc"), "since_day": c.get("since_day"),
               "load_after_build": c.get("latest_load_at_check") not in (None, r.get("latest_load"))}
        from_day = (r.get("statements") or {}).get("from_day") or r.get("expect_from")
        res["covers_window"] = not from_day or not c.get("since_day") or c["since_day"] <= from_day
        r.setdefault("later_checks", []).append(res)
        if r["sums"].get("pass") is None:
            r["sums"] = dict(res, source="console check")


def add_alerts(runs):
    prior_d, prior_gb = [], []
    for r in runs:
        a = []
        if r.get("failed"):
            a.append(("critical", "failed aggregates: %s" % ", ".join(r["failed"][:4])))
        if r["sums"].get("pass") is False:
            s = r["sums"]
            bad = [k for k, v in (s.get("checks") or {}).items() if v != "PASS"]
            if s.get("group_mismatches"):
                bad.append("group check %s of %s cells" % (s["group_mismatches"], s.get("group_cells")))
            a.append(("critical", "sums differ from the raw table: %s" % (", ".join(bad) or "see detail")))
        if r.get("outcome") in ("error", "timeout"):
            a.append(("critical", "%s ended: %s" % ("auto run" if r.get("auto") else "console run", r["outcome"])))
        d, gb = r.get("duration_s"), (r.get("statements") or {}).get("gb")
        if d and len(prior_d) >= ALERTS["min_history"]:
            med = statistics.median(prior_d)
            if d > ALERTS["slow_factor"] * med:
                a.append(("warning", "slow: %s vs median %s" % (fmt_s(d), fmt_s(med))))
        if gb and len(prior_gb) >= ALERTS["min_history"]:
            med = statistics.median(prior_gb)
            if gb > ALERTS["gb_factor"] * med:
                a.append(("warning", "read %.0f GB vs median %.0f GB" % (gb, med)))
        if (r.get("days_rewritten") or 0) > ALERTS["window_days"]:
            a.append(("warning", "rewrote %d business days (from %s)" % (r["days_rewritten"], (r.get("statements") or {}).get("from_day") or r.get("expect_from"))))
        if (r.get("statements") or {}).get("unbounded"):
            a.append(("warning", "statements with no day bound"))
        s = r["sums"]
        if s.get("source") == "console check" and not s.get("covers_window"):
            a.append(("info", "sums check covered business days from %s only" % s.get("since_day")))
        if s.get("source") == "console check" and s.get("load_after_build"):
            a.append(("info", "a load landed between build and sums check"))
        if r.get("valid") is False:
            a.append(("info", "a load landed during the checks"))
        r["alerts"] = [{"level": l, "text": t} for l, t in a]
        if r.get("auto") and str(r.get("sums_result") or "").startswith("inconclusive"):
            a.append(("info", "sums inconclusive: a load landed during the check"))
        if r.get("source", "").startswith(("console", "auto")):
            if d:
                prior_d.append(d)
            if gb:
                prior_gb.append(gb)


def fmt_s(s):
    s = int(s)
    return "%d s" % s if s < 120 else "%d min %02d s" % (s // 60, s % 60) if s < 7200 else "%.1f h" % (s / 3600)


if __name__ == "__main__":
    import sys
    d = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "runs", "mock")
    h = build("cli", d, [])
    for r in h["runs"]:
        print(r["source"], r["batch"], r.get("start"), r.get("duration_s"), r.get("days_rewritten"), (r.get("statements") or {}).get("gb"),
              r["sums"].get("pass"), [x["text"] for x in r["alerts"]])
    sys.exit(0)

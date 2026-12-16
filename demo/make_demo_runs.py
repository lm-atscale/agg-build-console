"""Write a synthetic day of hourly loads and incremental builds into runs/mock/, for demos and screenshots.

    python demo/make_demo_runs.py            # replaces runs/mock/ with 26 hours of history ending now
    python console.py --target mock          # then open the console

Everything here is invented: catalog sales_incr, fact FACT_SALES, warehouse MOCK_WH_XS. No customer data. The day has:
hourly main loads at :42 and a small feed at :12, normal 1-day builds of 1-3 minutes on XS, one load carrying 4 lines
dated four weeks back (two 29-day rewrites of about 30 minutes, as the grace re-reads it), and a night where the
scheduler held a wide window until 01:00.
"""
import json
import os
import random
import shutil
import sys
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = os.path.join(HERE, "..", "runs", "mock")
AGGS = ["agg_day_region", "agg_day_store", "agg_day_product", "agg_month_region", "agg_day_product_store", "d_product_group"]
TZ = timezone.utc   # the mock profile is Europe/London, which is UTC in winter
random.seed(7)


def stamp(t):
    return t.astimezone(TZ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " +0000"


def iso(t):
    return t.astimezone(timezone.utc).isoformat()


def build_statements(start, days, prefix):
    """DELETE + INSERT per aggregate, on one XS warehouse, about as long as the window needs."""
    out, t = [], start + timedelta(seconds=3)
    d0 = (start - timedelta(days=days - 1)).date()
    for i, a in enumerate(AGGS):
        for typ in ("DELETE", "INSERT"):
            secs = (random.uniform(1, 4) if typ == "DELETE" else random.uniform(3, 11)) * (1 + days / 2.0) * (2.2 if "product_store" in a else 1)
            secs = min(secs, 900)
            end = t + timedelta(seconds=secs)
            out.append({"st": t.strftime("%H:%M:%S"), "start_utc": t.strftime("%Y-%m-%d %H:%M:%S.000"), "end_utc": end.strftime("%Y-%m-%d %H:%M:%S.000"),
                        "type": typ, "status": "SUCCESS", "secs": round(secs), "exec_s": round(secs * 0.95, 1), "compile_s": 0.4,
                        "queued_s": 0.0, "blocked_s": 0.0, "retry_s": 0.0,
                        "gb": round((random.uniform(0.2, 1.5) if typ == "DELETE" else random.uniform(2, 9)) * days ** 0.9, 2),
                        "rows": random.randint(2_000, 90_000) * days if typ == "INSERT" else 0, "rows_ins": None, "cs_credits": 0.00002,
                        "error": None, "agg": "as_agg_%s_%s" % (prefix[i], a), "days": d0.isoformat(), "wh": "MOCK_WH_XS",
                        "wh_size": "X-Small", "wh_type": "STANDARD", "cluster": 1, "qid": "01demo-%06x" % random.randint(0, 2 ** 24)})
            t = end + timedelta(seconds=random.uniform(0.5, 2))
    return out, t


def main():
    if os.path.isdir(RUNS):
        shutil.rmtree(RUNS)
    auto = os.path.join(RUNS, "auto")
    os.makedirs(auto)
    now = datetime.now(timezone.utc)
    first = (now - timedelta(hours=26)).replace(minute=0, second=0, microsecond=0)
    prefix = ["%08x" % random.randint(0, 2 ** 32) for _ in AGGS]
    loads, cycles, rows = [], [], 2_300_000_000
    n, wm, late_once = 0, None, 0
    h = first
    while h + timedelta(minutes=47) < now:
        local_h = h.astimezone(TZ).hour
        small = h + timedelta(minutes=12, seconds=7)
        main_ = h + timedelta(minutes=42, seconds=17)
        n_small = random.randint(20_000, 60_000)
        busy = 1.0 if 7 <= local_h <= 21 else 0.15
        n_main = int(random.uniform(400_000, 1_200_000) * busy) + 10_000
        late = 0
        dmin = main_.astimezone(TZ).date()
        if late_once == 0 and h > first + timedelta(hours=14) and 10 <= local_h <= 12:
            late, dmin, late_once = 4, dmin - timedelta(days=28), 1
        elif random.random() < 0.15:
            late, dmin = random.randint(20, 400), dmin - timedelta(days=1)
        commit = main_ + timedelta(minutes=2, seconds=random.randint(0, 20))
        rows += n_small + n_main
        st = [{"ts": stamp(small), "n": n_small, "dmin": str(small.astimezone(TZ).date()), "dmax": str(small.astimezone(TZ).date()), "late": 0},
              {"ts": stamp(main_), "n": n_main, "dmin": str(dmin), "dmax": str(main_.astimezone(TZ).date()), "late": late}]
        loads.append({"stamp": stamp(main_), "last_altered": stamp(commit - timedelta(seconds=10)), "row_count": rows, "row_delta": n_main,
                      "commit_seen_utc": iso(commit), "settled_utc": iso(commit + timedelta(seconds=46)), "late": False,
                      "expected_utc": iso(h + timedelta(minutes=42, seconds=10)), "stamps": st, "lines": n_small + n_main})
        days = (main_.astimezone(TZ).date() - dmin).days + 1
        if late_once == 1 and late == 0:   # the build after the late one re-reads it through the grace
            days, late_once = 29, 2
        t_dec = commit + timedelta(seconds=50)
        window = {"from": str(main_.astimezone(TZ).date() - timedelta(days=days - 1)), "to": str(main_.astimezone(TZ).date()),
                  "days": days, "lines": n_small + n_main, "late_lines": late}
        if days > 14 and not (1 <= local_h < 4) and h.hour % 2 == 0 and late_once == 1:
            pass
        n += 1
        bid = "demo%04x-0000-4000-8000-%012x" % (n, random.randint(0, 2 ** 48))
        cycles.append({"t": iso(t_dec), "event": "decision", "action": "build", "reason": "new load", "warnings":
                       (["rewrite window %d days (from %s)" % (days, window["from"])] if days > 3 else []), "window": window,
                       "latest_load": stamp(main_), "watermark": wm, "watermark_how": "recorded by auto run %d" % (n - 1), "busy": [],
                       "armed": True, "paused": False, "load": stamp(main_), "build_type": "incremental"})
        stm, t_end = build_statements(t_dec + timedelta(seconds=2), days, prefix)
        wall = round((t_end - t_dec).total_seconds()) + 8
        fin = t_dec + timedelta(seconds=wall)
        sums_ok = not (late_once == 2 and days == 29 and random.random() < 0)
        rec = {"target": "mock", "catalog": {"name": "sales_incr", "id": "mock-0000-5000-8000-000000000001", "model": "sales"},
               "triggered_utc": iso(t_dec), "batch": bid, "auto": True, "build_type": "incremental", "auto_no": n, "trigger_by": "autorefresh.py",
               "decision": {"action": "build", "reason": "new load", "warnings": cycles[-1]["warnings"]}, "load": loads[-1],
               "latest_load_at_trigger": stamp(main_), "watermark_before": wm,
               "preflight": {"window": window, "latest_load": stamp(main_), "checked_utc": iso(t_dec)}, "done": True, "outcome": "finished",
               "wall_s": wall, "finished_utc": iso(fin), "failed": [], "load_to_fresh_s": round((fin - commit).total_seconds()),
               "statements_fetch": {"statements": len(stm)}, "sums_result": "exact" if sums_ok else "mismatch",
               "sums": {"pass": sums_ok, "checks": {"day_region": "PASS", "day_store": "PASS"},
                        "lines": ["day_region PASS exact", "day_store PASS exact"], "checked_utc": iso(fin + timedelta(seconds=40)),
                        "since_day": window["from"], "source": "autorefresh"}}
        name = "auto_%s.json" % t_dec.strftime("%Y%m%d_%H%M%S")
        json.dump(rec, open(os.path.join(RUNS, name), "w", encoding="utf-8"), indent=1)
        json.dump(stm, open(os.path.join(RUNS, "stmts_%s.json" % bid), "w", encoding="utf-8"), indent=1)
        cycles.append({"t": iso(fin), "event": "build", "auto_no": n, "batch": bid, "outcome": "finished", "wall_s": wall,
                       "load_to_fresh_s": rec["load_to_fresh_s"], "sums": rec["sums_result"]})
        wm = stamp(main_)
        h += timedelta(hours=1)
    with open(os.path.join(auto, "loads.jsonl"), "w", encoding="utf-8") as f:
        for x in loads:
            f.write(json.dumps(x) + "\n")
    with open(os.path.join(auto, "cycles.jsonl"), "w", encoding="utf-8") as f:
        for x in cycles:
            f.write(json.dumps(x) + "\n")
    last = cycles[-1]
    state = {"target": "mock", "armed": True, "pid": None, "phase": "waiting", "phase_since_utc": iso(now - timedelta(minutes=3)),
             "heartbeat_utc": iso(now), "catalog": {"name": "sales_incr", "id": "mock-0000-5000-8000-000000000001"},
             "load_source": "simulated", "last_stamp": wm, "last_load_seen_utc": loads[-1]["commit_seen_utc"], "last_load": loads[-1],
             "last_decision": [c for c in cycles if c["event"] == "decision"][-1],
             "last_build": {"auto_no": n, "batch": last["batch"], "outcome": "finished", "wall_s": last["wall_s"],
                            "load_to_fresh_s": last["load_to_fresh_s"], "sums_result": "exact"},
             "next_expected_utc": iso((now + timedelta(hours=1)).replace(minute=42, second=10, microsecond=0)),
             "schedule_how": "learned from 24 loads", "watermark": {"value": wm, "how": "recorded by auto run %d" % n}, "alert": None,
             "paused": False, "held": None}
    json.dump(state, open(os.path.join(auto, "state.json"), "w", encoding="utf-8"), indent=1)
    print("wrote %d builds and %d loads to %s" % (n, len(loads), os.path.normpath(RUNS)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Automatic incremental aggregate refresh: watch each fact-table load commit, then build, watch, verify, record.

Run by a person (a terminal, Windows Task Scheduler, or a systemd service). Watch only unless --arm.

    python autorefresh.py --config my-env.yml            # WATCH ONLY (default): detects loads, records what it would do. No trigger.
    python autorefresh.py --config my-env.yml --arm      # also triggers an incremental build after each load
    python autorefresh.py --config my-env.yml --once     # one cycle (wait for the next load, decide, act), then exit
    python autorefresh.py --target mock --arm            # simulated engine and simulated loads (one every --mock-every s)
    python autorefresh.py --selftest                     # offline test of the rules and the cycle on the mock (no network)
    python autorefresh.py --target mock --mock-rolling --arm   # rolling builds on the mock: two gated facts

Rolling builds (rolling.enabled): each cycle starts a gated batch (isDataReady=true) before the load is due, signals each
gated dataset into it when its load is seen (metadata only), and when one is late either asks the operator (the console
offers Keep waiting and Build what is ready), keeps waiting, or signals it at once (rolling.on_late). The batch builds what
is left when rolling.wait_minutes runs out. Released aggregates go live only when the whole batch ends.

With no warehouse reader in the config, loads are simulated every --local-every seconds (for a test engine).

What it changes:   only with --arm: POST /v1/aggregates-batch/catalogs/{catalog}/models/{model}?isFullBuild=false on the one
                   catalog the config allows (same guard as the console). Full builds (isFullBuild=true) only with
                   build.allow_full in the config AND --allow-full: for build.mode full, or after a watched
                   dimension table changes with dimensions.on_change full.
Writes:            runs/<config name>/auto/ (state.json, loads.jsonl, cycles.jsonl, scheduler.log, control files) and, per build,
                   runs/<config name>/auto_<time>.json (the console's history shows it as "auto run N"), stmts_<batch>.json, checks_<time>.json.
Control files:     runs/<name>/auto/PAUSE (watch and record, never trigger; the console's Pause button writes it),
                   runs/<name>/auto/APPROVE (build the next held build once), runs/<name>/auto/STOP (exit cleanly).
Warehouse reads:   metadata (INFORMATION_SCHEMA.TABLES) while waiting for a load; the fact table only with a load-stamp bound.
                   It polls only around the expected load time, so it does not keep the warehouse awake all hour.
Exit codes:        0 stopped (STOP file, Ctrl+C, --once done) | 1 failed to start | 3 refused by a safety rule (catalog guard,
                   second instance).
Secrets:           the AtScale token is read in-process from the environment variable the config names, never printed.
"""
import argparse
import json
import logging
import os
import statistics
import sys
import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import config as CF  # noqa: E402
import engine as E  # noqa: E402

EXIT_OK, EXIT_FAIL, EXIT_REFUSED = 0, 1, 3
log = logging.getLogger("autorefresh")

RULES = {
    "warn_days": 3,            # window wider than this: build with a warning
    "hold_days": 14,           # window wider than this: hold for the night window or approval
    "hold_lines": 50_000_000,  # lines in the window above this: hold too (a backfill)
    "night": (1, 4),           # local hours [start, end) when held builds run without approval (schedule.night)
    "blackout": None,          # ((h, m), (h, m)) local: never trigger in this window (schedule.blackout)
    "main_load_minutes": None,  # (first, last) minute of the main load's stamp; None = every load counts
    "mode": "partition",       # build.mode: partition | append | full
    "precheck_lead_s": 120,    # run the pre-checks this long before the expected load, so a problem shows before the load
    "poll_s": 20,              # metadata poll while a load is expected
    "late_poll_s": 120,        # after 'late_after_s' without a commit
    "late_after_s": 20 * 60,   # a load not committed this long after the expected time is late
    "give_up_s": 55 * 60,      # stop waiting for this hour's load; the next window picks it up
    "settle_s": 45,            # two equal row counts this far apart = load finished
    "settle_max_s": 15 * 60,
    "lead_s": 30,              # start polling this long before the learned commit time
    "default_commit_s": 51 * 60 + 30,  # seconds past the hour (UTC) the load usually commits, before anything is learned
    "build_timeout_s": 2 * 3600,
    "busy_retry_s": 60, "busy_wait_max_s": 30 * 60,
    "max_consecutive_failures": 2,      # then pause itself (writes PAUSE with the reason)
    "sums_lookback_days": 3,   # sums check from max(window start, today - this); keeps raw reads bounded
}


TZ = {"name": "UTC"}


def apply_config(cfg):
    """Take the schedule rules and time zone from the config."""
    sc = cfg.schedule
    for k in ("warn_days", "hold_days", "hold_lines", "default_commit_s", "sums_lookback_days"):
        RULES[k] = sc[k]
    RULES["night"] = tuple(sc["night"])
    RULES["blackout"] = tuple(tuple(x) for x in sc["blackout"]) if sc["blackout"] else None
    RULES["main_load_minutes"] = tuple(sc["main_load_minutes"]) if sc["main_load_minutes"] else None
    TZ["name"] = sc["timezone"]
    RULES["mode"] = cfg.build["mode"]


def now_utc():
    return datetime.now(timezone.utc)


def local_now():
    """The business's clock (schedule.timezone): the night window is their quiet time, not this machine's."""
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo(TZ["name"]))


def iso(d):
    return d.astimezone(timezone.utc).isoformat() if d else None


def parse_load_ts(s):
    """'2026-03-10 09:42:17.502 +0000' -> aware datetime."""
    if not s:
        return None
    s = str(s).strip()
    for f in ("%Y-%m-%d %H:%M:%S.%f %z", "%Y-%m-%d %H:%M:%S %z"):
        try:
            return datetime.strptime(s, f)
        except ValueError:
            pass
    return E.parse_ts(s)


# ------------------------------------------------------------------------------------------------ load sources
class WarehouseLoads:
    """Fact-table metadata and bounded reads through the configured warehouse reader (warehouse.py)."""
    name = "warehouse"

    def __init__(self, reader):
        self.s = reader

    def meta(self):
        return self.s.table_meta()

    def latest(self):
        return self.s.latest_load()

    def loads_after(self, ts):
        return self.s.loads_after(ts)

    def window(self, wm):
        return self.s.window(wm)


class SimLoads:
    """Mock, or a live engine with no warehouse reader: a simulated load every 'every' seconds. Window = today only, or a wide window when 'late' is set."""
    name = "simulated"

    def __init__(self, every, late_days=0, clock=time.time):
        self.every, self.late_days, self.clock, self.t0 = every, late_days, clock, clock()

    def _n(self):
        return int((self.clock() - self.t0) // self.every)

    def _stamp(self, k):
        d = datetime.fromtimestamp(self.t0 + k * self.every, timezone.utc).astimezone()
        return d.strftime("%Y-%m-%d %H:%M:%S.000 %z")

    def meta(self):
        k = self._n()
        return {"last_altered": self._stamp(k), "row_count": 1000 * (k + 1)}

    def latest(self):
        return self._stamp(self._n())

    def loads_after(self, ts):
        t = parse_load_ts(ts)
        return [{"ts": self._stamp(k), "n": 1000, "dmin": date.today().isoformat(), "dmax": date.today().isoformat(), "late": 0}
                for k in range(self._n() + 1) if parse_load_ts(self._stamp(k)) > t][-20:]

    def window(self, wm):
        today = date.today()
        days = [{"d": today.isoformat(), "n": 1000}]
        if self.late_days:
            days.insert(0, {"d": (today - timedelta(days=self.late_days)).isoformat(), "n": 3})
        return days


# ------------------------------------------------------------------------------------------------ decision rules
def in_night(local_dt, night=None):
    a, b = night or RULES["night"]
    return a <= local_dt.hour < b


def decide(window, latest, watermark, local_now, approved=False, rules=None):
    """Pure function: what to do with the current state. Returns (action, reason, warnings).
    action: build | hold | skip. window: {from, to, days, lines, late_lines} or None."""
    r = rules or RULES
    lt, wt = parse_load_ts(latest), parse_load_ts(watermark)
    if lt is None:
        return "skip", "no load stamp found", []
    if wt is not None and lt <= wt:
        return "skip", "no load newer than the watermark %s" % watermark, []
    if not window:
        return "skip", "no lines after the watermark minus grace", []
    warn = []
    mode = r.get("mode", "partition")
    if mode == "full":
        return "build", "new load: full build", warn
    if mode == "append":   # plain incremental: cost follows the new rows, not the oldest day; no day rewrite to hold
        if window.get("late_lines"):
            warn.append("%s late lines for earlier days: counted in append mode only if their load stamp is new" % format(window["late_lines"], ","))
        big = window["lines"] > r["hold_lines"]
    else:
        if window["days"] > r["warn_days"]:
            warn.append("rewrite window %d days (from %s)" % (window["days"], window["from"]))
        big = window["days"] > r["hold_days"] or window["lines"] > r["hold_lines"]
    if big and not (approved or in_night(local_now, r["night"])):
        return "hold", "window %d days, %s lines: held for %02d:00-%02d:00 %s or approval" % (
            window["days"], format(window["lines"], ","), r["night"][0], r["night"][1], TZ["name"]), warn
    return "build", ("approved held build" if big and approved else "night window" if big else "new load"), warn


def learned_commit_s(loads, default):
    """Seconds past the hour (UTC) to expect the main load's commit: the earliest of the recent main-feed commits seen,
    using the last 7 days in loads.jsonl. With schedule.main_load_minutes set, only loads whose stamp minute is in that
    range count (a smaller feed at another minute would otherwise pull the expected time)."""
    xs = []
    cut = now_utc() - timedelta(days=7)
    for l in loads:
        seen = E.parse_ts(l.get("commit_seen_utc"))
        st = parse_load_ts(l.get("stamp"))
        if not seen or seen < cut or not st:
            continue
        mm = RULES["main_load_minutes"]
        if not mm or mm[0] <= st.minute <= mm[1]:
            alt = parse_load_ts(l.get("last_altered")) or seen
            xs.append(alt.astimezone(timezone.utc).minute * 60 + alt.second)
    if len(xs) < 3:
        return default, "default (%d samples)" % len(xs)
    return int(min(statistics.median(xs), min(xs))), "learned from %d loads (median %ds, min %ds)" % (len(xs), statistics.median(xs), min(xs))


# ------------------------------------------------------------------------------------------------ the scheduler
class Scheduler:
    def __init__(self, a, cfg, app=None, loads=None, sleep=time.sleep, clock=now_utc):
        import console as C
        self.a, self.cfg, self.sleep, self.clock = a, cfg, sleep, clock
        self.app = app or C.App(SimpleNamespace(target=a.target, catalog=a.catalog, arm=False, poll=10), cfg)
        self.target = a.target
        self.armed = bool(a.arm)
        if loads is None and self.app.wh is not None:
            loads = WarehouseLoads(self.app.wh)
        self.loads = loads or SimLoads(a.mock_every if a.target == "mock" else a.local_every, getattr(a, "mock_late_days", 0))
        self.live_loads = isinstance(self.loads, WarehouseLoads)
        self.allow_full = bool(getattr(a, "allow_full", False)) and bool(cfg.build["allow_full"])
        wh = self.app.wh
        self.dims_meta = (lambda: wh.dims_meta(cfg.dimensions["watch"])) if (wh is not None and cfg.dimensions["watch"]) else None
        self.runs_dir = self.app.runs_dir
        self.dir = os.path.join(self.runs_dir, "auto")
        os.makedirs(self.dir, exist_ok=True)
        self.state_file = os.path.join(self.dir, "state.json")
        self.state = self._read_json(self.state_file) or {}
        self.state.update({"target": a.target, "armed": self.armed, "pid": os.getpid(), "started_utc": iso(self.clock()),
                           "rules": RULES, "catalog": None, "phase": "starting", "load_source": self.loads.name})
        self.failures = 0
        self.mono = time.monotonic       # elapsed time in rolling cycles (the selftest fast-forwards it)
        self.auto_no = len([f for f in os.listdir(self.runs_dir) if f.startswith("auto_") and f.endswith(".json")])

    # -------------------------------------------------------------------------- files
    @staticmethod
    def _read_json(p):
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def _write_json(self, p, obj):
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=1, default=str)
        os.replace(tmp, p)

    def _append(self, name, obj):
        with open(os.path.join(self.dir, name), "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, default=str) + "\n")

    def _jsonl(self, name, last=2000):
        p = os.path.join(self.dir, name)
        out = []
        try:
            with open(p, encoding="utf-8") as f:
                for line in f.readlines()[-last:]:
                    try:
                        out.append(json.loads(line))
                    except ValueError:
                        pass
        except OSError:
            pass
        return out

    def ctl(self, name):
        return os.path.exists(os.path.join(self.dir, name))

    def phase(self, p, **kw):
        self.state.update(kw)
        self.state["phase"], self.state["phase_since_utc"] = p, iso(self.clock())
        self.beat()
        log.info("phase %s %s", p, " ".join("%s=%s" % (k, v) for k, v in kw.items() if v is not None))

    def beat(self):
        self.state["heartbeat_utc"] = iso(self.clock())
        self.state["paused"] = self.ctl("PAUSE")
        self.state["pause_reason"] = self._pause_reason()
        self._write_json(self.state_file, self.state)

    def _pause_reason(self):
        try:
            with open(os.path.join(self.dir, "PAUSE"), encoding="utf-8") as f:
                return f.read().strip()[:300] or "paused"
        except OSError:
            return None

    def pause(self, reason):
        with open(os.path.join(self.dir, "PAUSE"), "w", encoding="utf-8") as f:
            f.write("%s %s" % (iso(self.clock()), reason))
        log.error("PAUSED: %s", reason)

    # -------------------------------------------------------------------------- sleeping that notices control files and laptop sleep
    def wait(self, seconds, why):
        """Sleep in short steps. Returns 'stop' if STOP appears, 'gap' if the clock jumped (laptop slept), else 'ok'."""
        end = time.monotonic() + seconds
        while True:
            left = end - time.monotonic()
            if left <= 0:
                return "ok"
            step = min(left, 10)
            w0 = time.time()
            self.sleep(step)
            jumped = time.time() - w0 - step
            if jumped > 120:
                log.warning("clock jumped %.0f s while waiting (%s): laptop slept or the process was suspended", jumped, why)
                self._append("cycles.jsonl", {"t": iso(self.clock()), "event": "gap", "seconds": round(jumped), "during": why})
                return "gap"
            if self.ctl("STOP"):
                return "stop"
            if self.state.get("held") and self.ctl("APPROVE"):
                return "approve"
            self.beat()

    # -------------------------------------------------------------------------- watermark
    def watermark(self):
        """The newest load stamp the last finished build saw. Own record first (newest of our builds, the console's and the
        hourly cycles' records for the engine's last batch, via console.App.watermark)."""
        try:
            wm = self.app.watermark()
        except Exception as e:  # noqa: BLE001
            wm = {"value": None, "how": "error: %s" % str(e)[:200]}
        own = self.state.get("watermark")
        if own and own.get("batch") and own.get("batch") == wm.get("batch") and own.get("value"):
            return own
        return wm

    # -------------------------------------------------------------------------- one cycle
    def expected_time(self):
        loads = self._jsonl("loads.jsonl")
        s, how = learned_commit_s(loads, RULES["default_commit_s"])
        s = max(0, s - RULES["lead_s"])
        now = self.clock()
        t = now.replace(minute=0, second=0, microsecond=0) + timedelta(seconds=s)
        last_seen = E.parse_ts(self.state.get("last_load_seen_utc"))
        st = parse_load_ts(self.state.get("last_stamp"))
        if st is not None and st.tzinfo is not None:
            # handled only if the recorded load is this hour's main load (stamp at or after the main load's first minute):
            # otherwise a restart that picks up an earlier, smaller load would skip this hour's main load
            first = (RULES["main_load_minutes"] or (0, 59))[0]
            handled = st >= now.replace(minute=0, second=0, microsecond=0) + timedelta(minutes=first)
        else:
            handled = bool(last_seen and last_seen >= t - timedelta(minutes=5))
        if t <= now and handled:
            t += timedelta(hours=1)     # this hour's load is already handled
        elif t + timedelta(seconds=RULES["give_up_s"]) <= now:
            t += timedelta(hours=1)
        return t, how

    def wait_for_load(self):
        """Wait until the expected time, then poll metadata until the fact table changes and settles. Returns a load dict, None
        (none this hour) or 'stop'."""
        if not self.live_loads:
            base = self.loads.meta()
            self.phase("waiting", next_expected_utc=None, schedule_how="simulated every %ss" % self.loads.every)
            while True:
                r = self.wait(5, "simulated load")
                if r in ("stop", "approve"):
                    return r
                m = self.loads.meta()
                if m["last_altered"] != base["last_altered"]:
                    return {"stamp": self.loads.latest(), "last_altered": m["last_altered"], "row_count": m["row_count"],
                            "row_delta": m["row_count"] - base["row_count"], "commit_seen_utc": iso(self.clock()), "late": False}
        t, how = self.expected_time()
        self.phase("waiting", next_expected_utc=iso(t), schedule_how=how)
        lead = (t - self.clock()).total_seconds() - RULES["precheck_lead_s"]
        r = None
        if lead > 0:
            r = self.wait(lead, "pre-check")
            if r in ("stop", "approve"):
                return r
            if r != "gap":
                self.precheck("before load")
                self.phase("waiting", next_expected_utc=iso(t), schedule_how=how)
        if r != "gap":
            r = self.wait(max(0, (t - self.clock()).total_seconds()), "next load")
        if r in ("stop", "approve"):
            return r
        if r == "gap":   # the laptop slept: loads may have committed meanwhile; catch up with one cycle now
            m = self.loads.meta()
            return {"stamp": self.loads.latest(), "last_altered": m["last_altered"], "row_count": m["row_count"], "row_delta": None,
                    "commit_seen_utc": iso(self.clock()), "late": False, "catch_up": True}
        # baseline = the last load we recorded, not "now": a load that committed while a build ran is then caught at once
        last = self.state.get("last_load") or {}
        base = {"last_altered": last["last_altered"], "row_count": last.get("row_count")} if last.get("last_altered") else self.loads.meta()
        t_poll = self.clock()
        self.phase("polling", baseline_last_altered=base["last_altered"])
        late = False
        # With schedule.main_load_minutes set, a smaller feed earlier in the hour can change the table before the main load.
        # Building on that and then again on the main load wastes a build. So a change whose newest stamp is before this
        # hour's main-load minute is noted as pending and polling goes on; if no main load comes before giving up, the
        # pending load is built instead.
        mm = RULES["main_load_minutes"]
        cutoff = t.replace(minute=0, second=0, microsecond=0) + timedelta(minutes=mm[0] if mm else 0)
        pending = None

        def main_load(m):
            nonlocal base, pending
            if not m or m["last_altered"] == base["last_altered"]:
                return False
            if not self.live_loads or not mm:
                return True
            st = parse_load_ts(self.loads.latest())
            if st is None or st.tzinfo is None or st >= cutoff:
                return True
            if pending is None:
                log.info("table changed since the last load, but the newest stamp is before :%02d; waiting for this hour's main load", mm[0])
            pending = {"stamp": self.loads.latest(), "last_altered": m["last_altered"], "row_count": m["row_count"],
                       "row_delta": (m["row_count"] or 0) - (base.get("row_count") or m["row_count"] or 0),
                       "commit_seen_utc": iso(self.clock()), "late": False, "expected_utc": iso(t), "pending_small_load": True}
            base = {"last_altered": m["last_altered"], "row_count": m["row_count"]}
            return False

        while True:
            el = (self.clock() - t_poll).total_seconds()
            if el > RULES["give_up_s"]:
                self._append("cycles.jsonl", {"t": iso(self.clock()), "event": "no_load", "expected_utc": iso(t),
                                              "pending": (pending or {}).get("stamp")})
                log.warning("no main load committed within %d min of %s%s", RULES["give_up_s"] // 60, iso(t),
                            "; building the earlier load instead" if pending else "")
                return pending
            if el > RULES["late_after_s"] and not late:
                late = True
                log.warning("load late: nothing committed %d min after the expected time", RULES["late_after_s"] // 60)
                self.state["alert"] = {"level": "warning", "text": "load late (expected %s)" % iso(t), "t": iso(self.clock())}
            m = self.loads.meta()
            if main_load(m):
                break
            r = self.wait(RULES["late_poll_s"] if late else RULES["poll_s"], "load commit")
            if r in ("stop", "approve"):
                return r
            m = self.loads.meta()
            if main_load(m):
                break
        seen = self.clock()
        self.phase("settling", last_altered=m["last_altered"])
        t_set, prev = time.monotonic(), m
        while True:
            if self.wait(RULES["settle_s"], "load settle") == "stop":
                return "stop"
            cur = self.loads.meta()
            if cur["row_count"] == prev["row_count"] and cur["last_altered"] == prev["last_altered"]:
                break
            prev = cur
            if time.monotonic() - t_set > RULES["settle_max_s"]:
                log.warning("fact table still changing after %d min; going ahead", RULES["settle_max_s"] // 60)
                break
        return {"stamp": self.loads.latest(), "last_altered": prev["last_altered"], "row_count": prev["row_count"],
                "row_delta": prev["row_count"] - base["row_count"], "commit_seen_utc": iso(seen), "settled_utc": iso(self.clock()),
                "late": late, "expected_utc": iso(t)}

    def record_load(self, ld):
        prev = self.state.get("last_stamp")
        try:
            detail = self.loads.loads_after(prev) if prev else []
        except Exception as e:  # noqa: BLE001
            detail = [{"error": str(e)[:200]}]
        ld = dict(ld, stamps=detail[-10:], lines=sum(int(x.get("n") or 0) for x in detail if "n" in x) or ld.get("row_delta"))
        self._append("loads.jsonl", ld)
        self.state.update({"last_stamp": ld["stamp"], "last_load_seen_utc": ld["commit_seen_utc"], "last_load": ld})
        if ((self.state.get("alert") or {}).get("text") or "").startswith("load late"):
            self.state["alert"] = None
        log.info("load %s committed (seen %s), %s lines, rows +%s", ld["stamp"], ld["commit_seen_utc"], ld.get("lines"), ld.get("row_delta"))
        return ld

    def precheck(self, when="before load"):
        """Cheap checks that must hold before a trigger: engine answers, no build running, and (with a warehouse reader and
        warehouse.aggregate_schema set) every active aggregate's table still exists in the warehouse. Returns {"ok", "problems", ...}; never raises."""
        out = {"t": iso(self.clock()), "when": when, "problems": []}
        try:
            aggs = self.app.aggregates(max_age=0)
            out["aggregates"] = len(aggs)
            out["busy"] = [a["label"] for a in aggs if a["status"] in E.BUSY]
            have = None
            if self.app.wh is not None:
                tables = [a["table"] for a in aggs if a.get("table")]
                have = self.app.wh.tables_present(tables)
            if have is not None:
                out["missing_tables"] = sorted(set(tables) - have)
                if out["missing_tables"]:
                    out["problems"].append("%d of %d aggregate tables not found in the aggregate schema: check warehouse.aggregate_schema "
                                           "and the build role's access before building" % (len(out["missing_tables"]), len(tables)))
            if when == "before trigger" and self.armed and self.target == "live":
                import modelcheck as MC
                g = MC.gate(self.app.eng, self.cfg, self.runs_dir)
                if g:
                    out["problems"].append(g)
        except Exception as e:  # noqa: BLE001
            out["problems"].append("pre-check failed: %s" % str(e)[:200])
        out["ok"] = not out["problems"]
        self.state["precheck"] = out
        if out["ok"]:
            a = self.state.get("alert") or {}
            if a.get("source") == "precheck" or "aggregate tables missing" in (a.get("text") or ""):
                self.state["alert"] = None     # the problem it reported is gone; the decisions table keeps the history
            log.info("pre-check ok (%s): %s aggregates, busy %s", when, out.get("aggregates"), out.get("busy") or "none")
        else:
            log.error("pre-check FAILED (%s): %s", when, "; ".join(out["problems"]))
            self.state["alert"] = {"level": "critical", "text": "; ".join(out["problems"]), "t": out["t"], "source": "precheck"}
            self._append("cycles.jsonl", dict(out, event="precheck"))
        return out

    def in_blackout(self):
        if not RULES["blackout"]:
            return False
        (h0, m0), (h1, m1) = RULES["blackout"]
        n = local_now()
        return (h0, m0) <= (n.hour, n.minute) < (h1, m1)

    def cycle(self, ld):
        """Decide and act on the current state after a load (or a periodic re-check of a held build)."""
        self.phase("preflight")
        pre = self.app._preflight()
        if pre.get("error"):
            raise RuntimeError("preflight: %s" % pre["error"])
        wm = self.watermark() if self.live_loads else (pre.get("watermark") or {})
        latest = pre.get("latest_load") if self.live_loads else (ld or {}).get("stamp") or self.loads.latest()
        if not self.live_loads:   # simulated loads: watermark = stamp our last build saw; window from the load source
            wm = self.state.get("watermark") or {"value": None, "how": "no build yet"}
            days = self.loads.window(wm.get("value"))
            d0, d1 = days[0]["d"], days[-1]["d"]
            pre["window"] = {"from": d0, "to": d1, "days": (date.fromisoformat(d1) - date.fromisoformat(d0)).days + 1,
                             "lines": sum(x["n"] for x in days), "late_lines": sum(x["n"] for x in days[:-1])}
        approved = self.ctl("APPROVE")
        action, reason, warn = decide(pre.get("window"), latest, wm.get("value"), local_now(), approved)
        kind = "full" if RULES["mode"] == "full" else "incremental"
        changed = self.check_dims()
        if changed:
            warn.append("dimension table changed: %s" % ", ".join(sorted(changed)))
            if self.cfg.dimensions["on_change"] == "full":
                kind = "full"
                action, reason = "build", "dimension table changed: full build so old periods pick up the new attributes"
            else:
                self.state["alert"] = {"level": "warning", "t": iso(self.clock()), "source": "dimensions",
                                       "text": "dimension table changed (%s): aggregates keep old attributes for old periods "
                                               "until a full build" % ", ".join(sorted(changed))}
                self.state["dims_seen"] = dict(self.state.get("dims_seen") or {}, **changed)
        busy = [a["label"] for a in self.app.aggregates(max_age=0) if a["status"] in E.BUSY]
        paused = self.ctl("PAUSE")
        cyc = {"t": iso(self.clock()), "event": "decision", "action": action, "reason": reason, "warnings": warn,
               "window": pre.get("window"), "latest_load": latest, "watermark": wm.get("value"), "watermark_how": wm.get("how"),
               "busy": busy, "armed": self.armed, "paused": paused, "load": (ld or {}).get("stamp"), "build_type": kind,
               "dims_changed": sorted(changed) if changed else None}
        if action == "build" and kind == "full" and not self.allow_full:
            cyc["action"] = "would build"
            cyc["reason"] = "%s; a full build needs build.allow_full and --allow-full" % reason
        elif action == "build" and (paused or not self.armed):
            cyc["action"] = "would build"
            cyc["reason"] = "%s; %s" % (reason, "paused" if paused else "watch only (not armed)")
        self._append("cycles.jsonl", cyc)
        self.state.update({"last_decision": cyc, "held": cyc if action == "hold" else None})
        log.info("decision %s: %s %s", cyc["action"], cyc["reason"], "; ".join(warn))
        if cyc["action"] != "build":
            return cyc
        if approved:
            try:
                os.remove(os.path.join(self.dir, "APPROVE"))
            except OSError:
                pass
        rec = self.build(pre, ld, cyc, latest, wm, kind)
        if kind == "full" and changed and isinstance(rec, dict) and rec.get("outcome") == "finished":
            self.state["dims_seen"] = dict(self.state.get("dims_seen") or {}, **changed)
        return rec

    def check_dims(self):
        """Watched dimension tables whose last-altered time differs from what was last acknowledged. The first look only
        records the times. Returns {table: last_altered} of the changed ones."""
        if not self.dims_meta:
            return {}
        try:
            now = self.dims_meta()
        except Exception as e:  # noqa: BLE001
            log.warning("dimension check failed: %s", str(e)[:200])
            return {}
        seen = self.state.get("dims_seen")
        if seen is None:
            self.state["dims_seen"] = dict(now)
            return {}
        return {t: v for t, v in now.items() if seen.get(t) not in (None, v)}

    def clear_to_trigger(self, cyc):
        """Wait out another build and the blackout window, then run the pre-checks. Returns None when a trigger may go
        ahead, else the updated decision (skip, blocked, or the decision as it stood on STOP)."""
        t_wait = time.monotonic()
        while True:
            busy = [a["label"] for a in self.app.aggregates(max_age=0) if a["status"] in E.BUSY]
            if not busy:
                break
            if time.monotonic() - t_wait > RULES["busy_wait_max_s"]:
                cyc.update({"action": "skip", "reason": "another build still running after %d min: %s" % (RULES["busy_wait_max_s"] // 60, busy)})
                self._append("cycles.jsonl", dict(cyc, event="busy_skip"))
                return cyc
            self.phase("waiting for another build", busy=busy)
            if self.wait(RULES["busy_retry_s"], "other build") == "stop":
                return cyc
        while self.in_blackout():
            self.phase("waiting out the blackout window")
            if self.wait(60, "blackout") == "stop":
                return cyc
        pc = self.precheck("before trigger")
        if not pc["ok"]:
            cyc.update({"action": "blocked", "reason": "; ".join(pc["problems"])})
            self._append("cycles.jsonl", dict(cyc, event="blocked"))
            log.error("not triggering: %s", cyc["reason"])
            return cyc
        return None

    def build(self, pre, ld, cyc, latest, wm, kind="incremental"):
        stop = self.clear_to_trigger(cyc)
        if stop is not None:
            return stop
        before = self.app.aggregates(max_age=0)
        t0 = self.clock()
        self.phase("triggering")
        log.warning("TRIGGER %s build on %s %s (window %s)", kind, self.target, pre["catalog"]["name"], pre.get("window"))
        r = self.app.eng.trigger_full(allowed=self.allow_full) if kind == "full" else self.app.eng.trigger_incremental()
        self.auto_no += 1
        rec = {"target": self.target, "catalog": pre["catalog"], "triggered_utc": iso(t0), "batch": r.get("batch"), "auto": True,
               "build_type": kind,
               "auto_no": self.auto_no, "trigger_by": "autorefresh.py", "decision": {k: cyc.get(k) for k in ("action", "reason", "warnings")},
               "load": ld, "latest_load_at_trigger": latest, "watermark_before": wm.get("value"),
               "preflight": {k: pre.get(k) for k in ("window", "latest_load", "watermark", "checked_utc")},
               "before": {a["label"]: {"status": a["status"], "batch": a["batch"], "instance": a["instance"]} for a in before},
               "done": False, "outcome": "running"}
        rec_file = os.path.join(self.runs_dir, "auto_%s.json" % t0.strftime("%Y%m%d_%H%M%S"))
        self._write_json(rec_file, rec)
        self.phase("building", batch=rec["batch"], auto_run=self.auto_no)
        rec.update(self.watch(rec["batch"]))
        return self.finish(rec, rec_file, pre, ld, latest)

    def finish(self, rec, rec_file, pre, ld, latest):
        """After the batch ends: load-to-fresh time, watermark, verify, alerts, records."""
        rec["done"] = True
        commit = E.parse_ts((ld or {}).get("commit_seen_utc"))
        if rec.get("finished_utc") and commit:
            rec["load_to_fresh_s"] = round((E.parse_ts(rec["finished_utc"]) - commit).total_seconds())
        self._write_json(rec_file, rec)
        ok = str(rec["outcome"]).startswith("finished")
        if ok:
            self.state["watermark"] = {"value": latest, "how": "recorded by auto run %d" % self.auto_no, "batch": rec["batch"]}
        self.verify(rec, rec_file, pre)
        self._write_json(rec_file, rec)
        self.state["last_build"] = {k: rec.get(k) for k in ("auto_no", "batch", "triggered_utc", "finished_utc", "outcome", "wall_s",
                                                             "load_to_fresh_s", "sums_result")}
        if ok and rec.get("sums_result") != "mismatch":
            self.failures = 0
            self.state["alert"] = None         # a good build supersedes earlier alerts; history and cycles.jsonl keep them
        else:
            self.failures += 1
            self.state["alert"] = {"level": "critical", "text": "auto run %d: %s, sums %s" % (self.auto_no, rec["outcome"], rec.get("sums_result")),
                                   "t": iso(self.clock())}
            if self.failures >= RULES["max_consecutive_failures"]:
                self.pause("%d builds in a row failed or mismatched (last: auto run %d, %s)" % (self.failures, self.auto_no, rec["outcome"]))
        log.info("auto run %d (batch %s) ended: %s in %s s, load to fresh %s s, sums %s", self.auto_no, rec["batch"], rec["outcome"],
                 rec.get("wall_s"), rec.get("load_to_fresh_s"), rec.get("sums_result"))
        self._append("cycles.jsonl", {"t": iso(self.clock()), "event": "build", "auto_no": self.auto_no, "batch": rec["batch"],
                                      "outcome": rec["outcome"], "wall_s": rec.get("wall_s"), "load_to_fresh_s": rec.get("load_to_fresh_s"),
                                      "sums": rec.get("sums_result")})
        return rec

    # -------------------------------------------------------------------------- rolling builds (rolling.enabled)
    def make_probes(self):
        """Gated datasets the scheduler signals itself, name -> function returning a marker that changes when the dataset
        loads (metadata only). The main fact uses the load source; others use rolling.datasets.<name>.table."""
        ro, out = self.cfg.rolling, {}
        if ro["main_dataset"]:
            out[ro["main_dataset"]] = lambda: (self.loads.meta() or {}).get("last_altered")
        wh = self.app.wh
        for name, d in ro["datasets"].items():
            if d.get("table") and wh is not None:
                out[name] = (lambda t=d["table"]: next(iter(wh.dims_meta([t]).values()), None))
        return out

    def rolling_cycle(self):
        """One rolling cycle: start a gated batch before the load is due, signal each gated dataset when its load is seen,
        prompt (or act) when one is late, then record the batch like any build. Returns the record, a decision, or 'stop'."""
        ro = self.cfg.rolling
        wait_m = ro["wait_minutes"]
        late_s = float(ro["late_after_minutes"] or wait_m * 0.75) * 60
        # 1. primed: the batch must already be waiting when the load lands, because a signal sent earlier is lost
        if self.live_loads:
            t, how = self.expected_time()
            if self.state.get("rolling_cycle_for") == iso(t):
                t += timedelta(hours=1)          # this hour's cycle already ran (its load may never have come)
            self.phase("primed: gated batch starts before the next load", next_expected_utc=iso(t), schedule_how=how)
            lead = (t - self.clock()).total_seconds() - RULES["precheck_lead_s"]
            if lead > 0 and self.wait(lead, "prime") == "stop":
                return "stop"
            self.state["rolling_cycle_for"] = iso(t)
        else:
            if self.wait(5, "next simulated cycle") == "stop":
                return "stop"
        cyc = {"t": iso(self.clock()), "event": "decision", "action": "build", "reason": "rolling: start the gated batch before the load",
               "warnings": [], "armed": True, "paused": False, "build_type": "gated", "busy": []}
        stop = self.clear_to_trigger(cyc)
        if stop is not None:
            self.state["last_decision"] = stop
            return stop
        pre = self.app._preflight()
        if pre.get("error"):
            if "readiness-gated" in pre["error"]:
                self.pause(pre["error"])
                return cyc
            raise RuntimeError("preflight: %s" % pre["error"])
        # 2. baselines: the last load each probe recorded, else the table as it is now
        probes = self.make_probes()
        seen_before = self.state.get("rolling_seen") or {}
        last = (self.state.get("last_load") or {}).get("last_altered")
        base = {}
        for n, f in probes.items():
            if n == ro["main_dataset"] and last:
                base[n] = last
            elif seen_before.get(n):
                base[n] = seen_before[n]
            else:
                try:
                    base[n] = f()
                except Exception as e:  # noqa: BLE001
                    log.warning("cannot read %s's table: %s", n, str(e)[:200])
                    base[n] = None
        base_rows = (self.state.get("last_load") or {}).get("row_count")
        wm = self.watermark() if self.live_loads else (self.state.get("watermark") or {"value": None, "how": "no build yet"})
        before = self.app.aggregates(max_age=0)
        t0 = self.clock()
        self.phase("triggering")
        r = self.app.eng.trigger_gated(wait_m)
        bid = r.get("batch")
        self.auto_no += 1
        log.warning("TRIGGER gated batch %s on %s %s (waits up to %d min for %s)", bid, self.target, pre["catalog"]["name"], wait_m,
                    ", ".join((pre.get("rolling") or {}).get("gated_datasets") or []))
        rec = {"target": self.target, "catalog": pre["catalog"], "triggered_utc": iso(t0), "batch": bid, "auto": True,
               "build_type": "gated", "gated": True, "wait_minutes": wait_m, "auto_no": self.auto_no, "trigger_by": "autorefresh.py",
               "decision": {k: cyc.get(k) for k in ("action", "reason", "warnings")}, "load": None, "watermark_before": wm.get("value"),
               "preflight": {k: pre.get(k) for k in ("window", "latest_load", "watermark", "checked_utc", "rolling")},
               "before": {a["label"]: {"status": a["status"], "batch": a["batch"], "instance": a["instance"]} for a in before},
               "signals": [], "late": None, "done": False, "outcome": "running"}
        rec_file = os.path.join(self.runs_dir, "auto_%s.json" % t0.strftime("%Y%m%d_%H%M%S"))
        self._write_json(rec_file, rec)
        self._append("cycles.jsonl", dict(cyc, batch=bid))
        self.state["last_decision"] = cyc
        # 3. the gate
        self.state["gate"], self.state["late"] = None, None
        self.phase("waiting for data", batch=bid, auto_run=self.auto_no)
        t_start, prompted, failed_alerted, settle, ld, g = self.mono(), False, False, {}, None, None
        while True:
            if self.mono() - t_start > wait_m * 60 + RULES["build_timeout_s"]:
                rec["outcome"] = "timeout"
                break
            if self.wait(self.a.poll, "gated batch") == "stop":
                rec["outcome"] = "stopped while the batch waits (the batch continues on the engine)"
                break
            try:
                g = self.app.gate.read(bid)
            except Exception as e:  # noqa: BLE001
                log.warning("gate read failed: %s", str(e)[:200])
                continue
            self.state["gate"] = {k: g.get(k) for k in ("batch", "status", "waiting", "released", "pending", "gated", "failed",
                                                        "built_waiting", "timed_out", "checked_utc")}
            self.state["gate"]["datasets"] = [{k: d.get(k) for k in ("name", "status", "signalled_by", "signalled_utc", "timed_out")}
                                              for d in g["datasets"] if d.get("gated")]
            if g["ended"]:
                break
            if g["failed"] and not failed_alerted:
                failed_alerted = True
                txt = ("auto run %d: %s failed while the batch waits; one failure fails the whole gated batch, so nothing in it "
                       "will go live" % (self.auto_no, ", ".join(g["failed"])))
                log.error(txt)
                self.state["alert"] = {"level": "critical", "text": txt, "t": iso(self.clock()), "source": "rolling"}
                self._append("cycles.jsonl", {"t": iso(self.clock()), "event": "gate_failure", "batch": bid, "failed": g["failed"]})
            if not g["parked"]:
                self.phase("building (gate released)", batch=bid, auto_run=self.auto_no)
                continue
            try:                                     # ready calls recorded before or since the batch started
                for sig in self.app.gate.replay(bid, gate=g):
                    rec["signals"].append(sig)
                    log.info("signalled %s (ready call from %s)%s", sig["dataset"], sig.get("ready_utc"),
                             "" if sig["reached"] else ": WARNING it reached no batch")
            except Exception as e:  # noqa: BLE001
                log.warning("ready replay failed: %s", str(e)[:200])
            for name, f in probes.items():           # a load seen on two polls in a row (settled) is signalled
                if name not in g["pending"]:
                    continue
                try:
                    cur = f()
                except Exception as e:  # noqa: BLE001
                    log.warning("cannot read %s's table: %s", name, str(e)[:200])
                    continue
                if cur is None or cur == base.get(name):
                    continue
                if settle.get(name) != cur:
                    settle[name] = cur
                    continue
                sig = self.app.gate.signal(bid, name, by="scheduler", gate=g)
                rec["signals"].append(sig)
                self.state["rolling_seen"] = dict(self.state.get("rolling_seen") or {}, **{name: cur})
                log.info("signalled %s (load seen)%s", name, "" if sig["reached"] else ": WARNING it reached no batch")
                if name == ro["main_dataset"]:
                    m = self.loads.meta()
                    ld = self.record_load({"stamp": self.loads.latest(), "last_altered": m["last_altered"], "row_count": m["row_count"],
                                           "row_delta": (m["row_count"] or 0) - (base_rows if base_rows is not None else m["row_count"] or 0),
                                           "commit_seen_utc": iso(self.clock()), "late": prompted})
                    rec["load"] = ld
            if self.ctl("KEEP_WAITING"):
                try:
                    os.remove(os.path.join(self.dir, "KEEP_WAITING"))
                except OSError:
                    pass
                if rec["late"]:
                    rec["late"]["choice"] = "keep waiting"
                self.state["late"] = None
                log.info("operator chose to keep waiting for %s", ", ".join(g["pending"]))
            if not prompted and self.mono() - t_start > late_s and g["pending"]:
                prompted = True
                rec["late"] = {"t": iso(self.clock()), "pending": g["pending"], "after_min": round(late_s / 60, 1), "policy": ro["on_late"]}
                txt = "%s not loaded %d min after the gated batch started" % (", ".join(g["pending"]), late_s // 60)
                self._append("cycles.jsonl", {"t": iso(self.clock()), "event": "late", "batch": bid, "pending": g["pending"], "policy": ro["on_late"]})
                if ro["on_late"] == "build":
                    log.warning("%s: building what is ready (rolling.on_late build)", txt)
                    rec["late"]["choice"] = "build what is ready (policy)"
                    rec["signals"] += self.app.gate.signal_pending(bid, by="scheduler (late)")
                elif ro["on_late"] == "prompt":
                    log.warning("%s: asking the operator", txt)
                    self.state["late"] = {"t": iso(self.clock()), "batch": bid, "pending": g["pending"], "text": txt,
                                          "deadline_utc": iso(t0 + timedelta(minutes=wait_m))}
                    self.state["alert"] = {"level": "warning", "text": txt + ": keep waiting, or build what is ready", "t": iso(self.clock()),
                                           "source": "rolling"}
                else:
                    log.warning("%s: waiting (rolling.on_late wait)", txt)
        # 4. the batch ended (or we stopped): record it like any build
        self.state["late"] = None
        if g and g.get("ended"):
            try:
                self.app.gate.close(bid, rec["triggered_utc"], g.get("gated"))
            except Exception as e:  # noqa: BLE001
                log.warning("ready close failed: %s", str(e)[:200])
        aggs = self.app.aggregates(max_age=0)
        rec["wall_s"] = round(self.mono() - t_start)
        if rec["outcome"] == "running":
            g = g or {}
            rec["gate"] = g
            rec["finished_utc"] = iso(self.clock())
            rec["after"] = {x["label"]: {"status": x["status"], "batch": x["batch"], "rows": x["rows"]} for x in aggs}
            rec["failed"] = [x["label"] for x in aggs if x["status"] in E.FAILED]
            rec["timed_out"] = g.get("timed_out") or []
            if rec["failed"] or g.get("status") == "failed":
                rec["outcome"] = "batch failed (nothing went live)"
            elif rec["timed_out"]:
                rec["outcome"] = "finished on timeout (%s never signalled)" % ", ".join(rec["timed_out"])
            else:
                rec["outcome"] = "finished"
        latest = self.loads.latest()
        return self.finish(rec, rec_file, pre, ld, latest)

    def watch(self, bid):
        t0, seen = time.monotonic(), False
        while time.monotonic() - t0 < RULES["build_timeout_s"]:
            if self.wait(self.a.poll, "build") == "stop":
                return {"outcome": "stopped while building (build continues on the engine)"}
            try:
                aggs = self.app.aggregates(max_age=0)
            except Exception as e:  # noqa: BLE001
                log.warning("aggregate poll failed: %s", str(e)[:200])
                continue
            mine = [x for x in aggs if bid and x.get("batch") == bid]
            busy = [x for x in aggs if x["status"] in E.BUSY]
            try:
                batch = self.app.eng.batch_instances(bid) if bid else []
            except Exception as e:  # noqa: BLE001
                log.warning("batch instance poll failed: %s", str(e)[:200])
                batch = []
            if batch and not busy and all(x["status"] in E.FAILED for x in batch):
                msgs = [x["message"] for x in batch if x.get("message")]
                err = next((m for m in msgs if "batch" not in m.lower()[:20]), msgs[0] if msgs else "")
                log.error("batch %s failed: %d instances failed: %s", bid, len(batch), err[:300])
                return {"wall_s": round(time.monotonic() - t0), "finished_utc": iso(self.clock()), "outcome": "batch failed",
                        "failed": [x["label"] for x in batch], "error": err[:500]}
            seen = seen or bool(mine) or bool(busy)
            self.state["progress"] = {"done": sum(1 for x in mine if x["status"] not in E.BUSY), "of": len(aggs), "busy": [x["label"] for x in busy]}
            if seen and not busy and time.monotonic() - t0 > 15:
                failed = [x["label"] for x in aggs if x["status"] in E.FAILED]
                return {"wall_s": round(time.monotonic() - t0), "finished_utc": iso(self.clock()), "failed": failed,
                        "after": {x["label"]: {"status": x["status"], "batch": x["batch"], "rows": x["rows"]} for x in aggs},
                        "outcome": "failed aggregates" if failed else "finished"}
        return {"outcome": "timeout", "wall_s": round(time.monotonic() - t0)}

    def verify(self, rec, rec_file, pre):
        """Statements with timing (with a warehouse reader) and a sums check for the rewritten days. A load landing during the check makes the
        result inconclusive, not a mismatch."""
        if self.target == "mock" or not str(rec["outcome"]).startswith("finished"):
            return
        self.phase("verifying", batch=rec["batch"])
        if self.app.wh is not None:
            try:
                rec["statements_fetch"] = self.app._fetch_statements(rec["batch"])
            except Exception as e:  # noqa: BLE001
                rec["statements_fetch"] = {"error": str(e)[:200]}
        if not self.cfg.sums_check["command"]:
            rec["sums_result"] = "not configured"
            return
        w = (pre.get("window") or {})
        floor = (date.today() - timedelta(days=RULES["sums_lookback_days"])).isoformat()
        since = max(w.get("from") or floor, floor)
        try:
            res = self.app._sums(since)
        except Exception as e:  # noqa: BLE001
            rec["sums_result"] = "error"
            rec["sums_error"] = str(e)[:300]
            return
        lines = res.get("lines") or []
        import history as H
        checks = H._sums_from_compare(lines)
        passed = res.get("exit") == 0 and bool(checks) and all(v == "PASS" for v in checks.values())
        moved = self.app.wh is not None and res.get("latest_load_at_check") not in (None, rec.get("latest_load_at_trigger"))
        rec["sums_result"] = "exact" if passed else ("inconclusive (load during check)" if moved else "mismatch")
        rec["sums_since_day"] = since
        rec["sums_covers_window"] = not w.get("from") or since <= w["from"]
        rec["sums"] = {"pass": True if passed else (None if moved else False), "checks": H._sums_from_compare(lines), "lines": lines,
                       "checked_utc": res.get("checked_utc"), "since_day": since, "source": "autorefresh"}

    # -------------------------------------------------------------------------- main loop
    def run(self, once=False):
        cat = self.app.eng.catalog(refresh=True)
        self.state["catalog"] = cat
        log.info("autorefresh on %s, catalog %s (%s), %s, load source %s", self.target, cat["name"], cat["id"],
                 "ARMED: triggers incremental builds" if self.armed else "WATCH ONLY", self.loads.name)
        backoff = [60, 120, 300, 600]
        errs = 0
        while True:
            if self.ctl("STOP"):
                log.info("STOP file found; exiting")
                try:
                    os.remove(os.path.join(self.dir, "STOP"))
                except OSError:
                    pass
                self.phase("stopped")
                return EXIT_OK
            try:
                if self.app.gate is not None and self.armed and not self.ctl("PAUSE"):
                    # rolling builds: the batch is started before the load and the load is signalled into it
                    if self.rolling_cycle() == "stop":
                        continue
                    errs = 0
                    if once:
                        self.phase("done (once)")
                        return EXIT_OK
                    continue
                held = self.state.get("held")
                if held and (self.ctl("APPROVE") or in_night(local_now())):
                    log.info("re-checking held build (%s)", "approved" if self.ctl("APPROVE") else "night window")
                    self.cycle(None)
                ld = self.wait_for_load()
                if ld in ("stop", "approve"):
                    continue
                if ld:
                    ld = self.record_load(ld)
                    self.cycle(ld)
                errs = 0
            except E.Refused as e:
                log.error("refused: %s", e)
                self.state["alert"] = {"level": "critical", "text": "refused: %s" % str(e)[:200], "t": iso(self.clock())}
                if "refused catalog" in str(e) or "not allowed" in str(e) or "found" in str(e):
                    self.phase("refused")
                    return EXIT_REFUSED
                errs += 1
            except Exception as e:  # noqa: BLE001
                errs += 1
                log.exception("cycle error (%d in a row)", errs)
                self.state["alert"] = {"level": "warning", "text": "%s: %s" % (type(e).__name__, str(e)[:200]), "t": iso(self.clock())}
            if once:
                self.phase("done (once)")
                return EXIT_OK
            if errs:
                d = backoff[min(errs, len(backoff)) - 1]
                self.phase("backing off", backoff_s=d)
                self.wait(d, "backoff")


# ------------------------------------------------------------------------------------------------ single instance
def take_lock(path):
    try:
        import psutil
    except ImportError:
        psutil = None
    try:
        with open(path, encoding="utf-8") as f:
            pid = int(json.load(f).get("pid"))
        if psutil and psutil.pid_exists(pid) and "python" in (psutil.Process(pid).name() or "").lower() and pid != os.getpid():
            return pid
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    except Exception:  # noqa: BLE001  (psutil.NoSuchProcess and friends)
        pass
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"pid": os.getpid(), "started_utc": iso(now_utc())}, f)
    return None


# ------------------------------------------------------------------------------------------------ selftest
def selftest():
    """Offline: rules, schedule learning, and two full cycles on the mock engine with simulated loads (sleep is fast-forwarded)."""
    import tempfile
    ok = True

    def check(name, cond):
        nonlocal ok
        print(("PASS " if cond else "FAIL ") + name)
        ok = ok and bool(cond)

    night = datetime(2026, 12, 14, 3, 0).astimezone()
    day = datetime(2026, 12, 14, 14, 0).astimezone()
    w1 = {"from": "2026-12-14", "to": "2026-12-14", "days": 1, "lines": 50000, "late_lines": 0}
    w80 = {"from": "2026-01-01", "to": "2026-03-20", "days": 80, "lines": 90000, "late_lines": 500}
    wbig = {"from": "2026-12-12", "to": "2026-12-14", "days": 3, "lines": 60_000_000, "late_lines": 0}
    L, W = "2026-03-23 14:42:17.000 +0000", "2026-03-23 13:42:17.000 +0000"
    check("new load, 1 day -> build", decide(w1, L, W, day)[0] == "build")
    check("no newer load -> skip", decide(w1, W, W, day)[0] == "skip")
    check("no window -> skip", decide(None, L, W, day)[0] == "skip")
    check("80-day window by day -> hold", decide(w80, L, W, day)[0] == "hold")
    check("80-day window at night -> build", decide(w80, L, W, night)[0] == "build")
    check("80-day window approved -> build", decide(w80, L, W, day, approved=True)[0] == "build")
    check("60 M lines -> hold", decide(wbig, L, W, day)[0] == "hold")
    a, _, warn = decide({"from": "2026-12-08", "to": "2026-12-14", "days": 7, "lines": 900, "late_lines": 3}, L, W, day)
    check("7-day window -> build with warning", a == "build" and warn)
    RULES["mode"] = "append"
    check("append mode: 80-day window by day -> build (no day rewrite)", decide(w80, L, W, day)[0] == "build")
    check("append mode: 60 M lines -> hold", decide(wbig, L, W, day)[0] == "hold")
    RULES["mode"] = "full"
    check("full mode: new load -> build", decide(w80, L, W, day)[1].endswith("full build"))
    RULES["mode"] = "partition"
    fc = CF.mock()
    try:
        E.make_engine("mock", fc).trigger_full(allowed=True)
        check("full trigger refused without build.allow_full", False)
    except E.Refused:
        check("full trigger refused without build.allow_full", True)
    fc.build["allow_full"] = True
    try:
        E.make_engine("mock", fc).trigger_full(allowed=False)
        check("full trigger refused without --allow-full", False)
    except E.Refused:
        check("full trigger refused without --allow-full", True)
    ds = Scheduler.__new__(Scheduler)
    ds.state, ds.cfg = {}, fc
    seq = [{"D.S.DIM": "t1"}, {"D.S.DIM": "t1"}, {"D.S.DIM": "t2"}]
    ds.dims_meta = lambda: seq.pop(0)
    check("dimension watch: first look records, no change", ds.check_dims() == {} and ds.check_dims() == {})
    check("dimension watch: changed table reported", ds.check_dims() == {"D.S.DIM": "t2"})
    base = now_utc() - timedelta(hours=1)
    loads = [{"commit_seen_utc": iso(base), "stamp": "2026-03-23 1%d:42:17.000 +0000" % k, "lines": 5000,
              "last_altered": "2026-03-23 1%d:43:1%d.000 +0000" % (k, k)} for k in range(5)]
    s, how = learned_commit_s(loads, 9999)
    check("learned commit second-of-hour = 43:10 (%s)" % how, s == 43 * 60 + 10)
    check("too few samples -> default", learned_commit_s(loads[:2], 1234)[0] == 1234)
    cfg = CF.mock()
    cfg.catalog["refuse"] = [{"name": "sales_main", "id": "id-main"}]
    check("guard refuses a refused catalog by name", _raises(lambda: E.check_catalog(cfg, {"name": "sales_main", "id": "x"}, [1])))
    check("guard refuses a refused catalog by id", _raises(lambda: E.check_catalog(cfg, {"name": "sales_incr", "id": "id-main"}, [1])))
    check("guard refuses another catalog", _raises(lambda: E.check_catalog(cfg, {"name": "other", "id": "y"}, [1])))
    check("guard allows the configured catalog", not _raises(lambda: E.check_catalog(cfg, {"name": "sales_incr", "id": "z"}, [1])))
    cfg.catalog["id"] = "pinned"
    check("guard refuses the right name with the wrong pinned id", _raises(lambda: E.check_catalog(cfg, {"name": "sales_incr", "id": "z"}, [1])))
    cfg = CF.mock()
    RULES["main_load_minutes"] = (40, 45)
    check("main-load minutes filter learning", learned_commit_s(loads + [dict(loads[0], stamp="2026-03-23 10:05:00.000 +0000",
          last_altered="2026-03-23 10:18:00.000 +0000")], 9999)[0] == 43 * 60 + 10)
    RULES["main_load_minutes"] = None

    # two cycles on the mock engine, simulated clock
    tmp = tempfile.mkdtemp(prefix="autorefresh_selftest_")
    import console as C
    fake = {"t": time.time()}

    def fsleep(s):
        fake["t"] += s

    loads_src = SimLoads(every=300, clock=lambda: fake["t"])
    a1 = SimpleNamespace(target="mock", catalog=None, arm=True, poll=5, mock_every=300, local_every=300, mock_late_days=0)
    app = C.App(SimpleNamespace(target="mock", catalog=None, arm=False, poll=5), cfg)
    app.runs_dir = tmp
    app._sums = lambda since: {"exit": 0, "lines": ["day_region PASS exact", "day_store PASS exact"], "checked_utc": iso(now_utc())}
    try:
        sch = Scheduler(a1, cfg, app=app, loads=loads_src, sleep=fsleep)
        # the mock engine builds in real time: let watch() wait for real while the fake clock runs the load source
        def fwait(seconds, why):
            fsleep(seconds)
            if why == "build":
                orig_sleep(min(seconds, 3))
            return "stop" if sch.ctl("STOP") else "ok"
        sch.wait = fwait
        ld = sch.wait_for_load()
        check("simulated load detected", isinstance(ld, dict) and ld.get("stamp"))
        ld = sch.record_load(ld)
        rec = sch.cycle(ld)
        check("cycle 1 built and finished (%s)" % rec.get("outcome"), rec.get("outcome") == "finished" and rec.get("batch"))
        import history as H
        check("sums lines parsed", H._sums_from_compare(["day_region PASS exact", "day_store FAIL 3 cells", "saved x.json"])
              == {"day_region": "PASS", "day_store": "FAIL"})
        check("auto run file written", any(f.startswith("auto_") for f in os.listdir(tmp)))
        rec2 = sch.cycle(None)
        check("cycle 2 with no new load -> skip (%s)" % rec2.get("action"), rec2.get("action") == "skip")
        open(os.path.join(sch.dir, "PAUSE"), "w").close()
        fsleep(301)
        rec3 = sch.cycle({"stamp": loads_src.latest()})
        check("paused -> would build, no trigger (%s)" % rec3.get("action"), rec3.get("action") == "would build")
        import history as H
        runs = H.build("mock", tmp, [])["runs"]
        check("history shows auto run 1", any(r.get("source") == "auto run 1" for r in runs))
        ok = selftest_rolling(check, tmp) and ok
    finally:
        for h in list(log.handlers):
            log.removeHandler(h)
    if ok:
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)   # keep the files only when something failed
    print("selftest %s%s" % ("PASSED" if ok else "FAILED", "" if ok else " (files kept in %s)" % tmp))
    return EXIT_OK if ok else EXIT_FAIL


def selftest_rolling(check, tmp_root):
    """Rolling builds on the mock engine: config rules, the gate, and five scheduler cycles (signals, late prompt answered from
    the console, late policy build, timeout, one failure). The mock builds in real time at 1/20 speed; the clock is faked."""
    import console as C
    import rolling as RL
    bad = [({"wait_minutes": 0}, "wait 0"), ({"on_late": "maybe"}, "on_late"), ({"late_after_minutes": 90}, "late after wait"),
           ({"datasets": {"x": {"tabel": "A.B.C"}}}, "dataset key")]
    for over, name in bad:
        c = CF.mock(rolling=True)
        c.rolling.update(over)
        check("rolling config refused: %s" % name, _raises_cfg(lambda: CF.validate(c)))
    c = CF.mock(rolling=True)
    c.build["mode"], c.build["allow_full"] = "full", True
    check("rolling config refused with build.mode full", _raises_cfg(lambda: CF.validate(c)))

    cfg = CF.mock(rolling=True)
    tmp = os.path.join(tmp_root, "rolling")
    os.makedirs(tmp, exist_ok=True)
    app = C.App(SimpleNamespace(target="mock", catalog=None, arm=True, poll=1), cfg)
    app.runs_dir, app.gate = tmp, RL.Gate(app.eng, tmp)
    eng = app.eng
    eng.speed = 0.05

    # the gate on its own
    check("signal with no batch waiting reaches nothing", eng.signal(eng.DS_IDS["fact_sales"]) == [])
    b = eng.trigger_gated(1)["batch"]
    g = app.gate.read(b)
    check("gated batch parks (%s, waiting %s)" % (g["status"], g["waiting"]), g["parked"] and g["waiting"] == 6 and
          sorted(g["pending"]) == ["fact_returns", "fact_sales"])
    check("a second batch is refused while one waits", _raises(lambda: eng.trigger_gated(1)))
    check("preflight check passes on the mock", not app._preflight().get("error"))
    check("a dataset outside the gate is refused", _raises(lambda: app.gate.signal(b, "dim_product", by="test")))
    r = app.gate.signal(b, "fact_sales", by="test")
    check("signal reaches the waiting batch", r["reached"])
    check("the same dataset twice is refused", _raises(lambda: app.gate.signal(b, "fact_sales", by="test")))
    orig_sleep(4.5)
    st = {x["label"]: x["status"] for x in eng.batch_instances(b)}
    check("released aggregates built but not live (%s)" % st["agg_day_region"], st["agg_day_region"] == "done"
          and st["agg_day_product_store"] == "new")
    app.signal({"batch": b, "all": True})
    orig_sleep(5)
    g = app.gate.read(b)
    check("batch ends and goes live together (%s)" % g["status"], g["ended"] and
          all(x["status"] == "active" for x in eng.batch_instances(b)) and not g["timed_out"])
    check("signal log names who signalled", {s["by"] for s in app.gate.signals(b)} == {"test", "console"})

    # the scheduler
    fake = {"t": time.time()}

    def fsleep(s):
        fake["t"] += s

    def make(**ro):
        cfg.rolling.update(ro)
        a = SimpleNamespace(target="mock", catalog=None, arm=True, poll=30, mock_every=300, local_every=300, mock_late_days=0)
        sch = Scheduler(a, cfg, app=app, loads=SimLoads(every=300, clock=lambda: fake["t"]), sleep=fsleep)
        sch.mono = lambda: fake["t"]
        sch.state.pop("rolling_seen", None)

        def fwait(seconds, why):
            fsleep(seconds)
            if why in ("gated batch", "build"):
                orig_sleep(0.4)
            return "stop" if sch.ctl("STOP") else "ok"
        sch.wait = fwait
        return sch

    def returns_probe(after_calls):
        n = {"c": 0}

        def f():
            n["c"] += 1
            return "v1" if after_calls is not None and n["c"] > after_calls else "v0"
        return f

    sch = make(on_late="prompt", late_after_minutes=8, wait_minutes=10)
    sch.make_probes = (lambda base=sch.make_probes: dict(base(), fact_returns=returns_probe(3)))
    rec = sch.rolling_cycle()
    check("rolling cycle: both facts signalled by the scheduler (%s)" % rec.get("outcome"), rec.get("outcome") == "finished"
          and sorted(s["dataset"] for s in rec["signals"]) == ["fact_returns", "fact_sales"] and all(s["reached"] for s in rec["signals"]))
    check("rolling cycle: main fact load recorded", (rec.get("load") or {}).get("stamp") and sch.state.get("last_stamp"))
    check("rolling cycle: watermark moved", (sch.state.get("watermark") or {}).get("batch") == rec["batch"])

    sch = make(on_late="prompt", late_after_minutes=4, wait_minutes=10)
    answered = {}

    def late_hook(base=sch.make_probes):
        probes = dict(base(), fact_returns=returns_probe(None))
        inner = probes["fact_returns"]

        def f():
            late = sch.state.get("late")
            if late and not answered:
                answered["prompt"] = dict(late)
                answered["res"] = app.signal({"batch": late["batch"], "all": True})   # the console's Build what is ready
            return inner()
        probes["fact_returns"] = f
        return probes
    sch.make_probes = late_hook
    rec = sch.rolling_cycle()
    check("late fact: operator prompted (%s)" % (answered.get("prompt") or {}).get("text"),
          (answered.get("prompt") or {}).get("pending") == ["fact_returns"])
    check("late fact: Build what is ready from the console finishes the cycle (%s)" % rec.get("outcome"),
          rec.get("outcome") == "finished" and (rec.get("late") or {}).get("pending") == ["fact_returns"]
          and any(s["by"] == "console" for s in app.gate.signals(rec["batch"])))
    check("late fact: prompt cleared after the batch", sch.state.get("late") is None)

    sch = make(on_late="build", late_after_minutes=4, wait_minutes=10)
    sch.make_probes = (lambda base=sch.make_probes: dict(base(), fact_returns=returns_probe(None)))
    rec = sch.rolling_cycle()
    check("late policy build: signals the late fact itself (%s)" % (rec.get("late") or {}).get("choice"),
          rec.get("outcome") == "finished" and (rec.get("late") or {}).get("choice", "").startswith("build what is ready"))

    sch = make(on_late="wait", late_after_minutes=None, wait_minutes=0.05)
    sch.make_probes = lambda: {}
    rec = sch.rolling_cycle()
    check("no signal: batch builds on the timeout, reported from our own log (%s)" % rec.get("outcome"),
          str(rec.get("outcome")).startswith("finished on timeout") and sorted(rec.get("timed_out") or []) == ["fact_returns", "fact_sales"])

    sch = make(on_late="prompt", late_after_minutes=8, wait_minutes=10)
    eng.fail_next = "agg_day_region"
    sch.make_probes = (lambda base=sch.make_probes: dict(base(), fact_returns=returns_probe(12)))
    rec = sch.rolling_cycle()
    check("one failure fails the whole gated batch (%s)" % rec.get("outcome"), rec.get("outcome") == "batch failed (nothing went live)"
          and len(rec.get("failed") or []) == 6)
    check("failure alerted while the batch still waited", any(x.get("event") == "gate_failure" for x in sch._jsonl("cycles.jsonl")))

    # ready calls: recorded with no batch waiting, replayed by the next gated batch, one record releases one batch
    c = CF.mock(rolling=True)
    c.rolling["ready_max_age_minutes"] = 0
    check("rolling config refused: ready_max_age_minutes 0", _raises_cfg(lambda: CF.validate(c)))
    app.gate = RL.Gate(eng, tmp, cfg.rolling)
    check("ready call for a dataset the config does not name is refused",
          _raises(lambda: RL.record_ready(tmp, cfg.rolling, "dim_product", "etl")))
    orig_sleep(3)
    r = app.ready({"dataset": "fact_returns", "by": "etl"})
    check("ready call with no batch waiting is kept (%s)" % r["next"], not r["applied"] and
          [x["dataset"] for x in app.gate.ready_records() if x["usable"]] == ["fact_returns"])
    sch = make(on_late="wait", late_after_minutes=None, wait_minutes=10)
    sch.make_probes = (lambda base=sch.make_probes: dict(base(), fact_returns=returns_probe(None)))
    rec = sch.rolling_cycle()
    byds = {x["dataset"]: x["by"] for x in rec.get("signals") or []}
    check("next gated batch replays the ready call (%s; %s)" % (rec.get("outcome"), byds), rec.get("outcome") == "finished"
          and byds.get("fact_returns") == "etl (ready call)" and byds.get("fact_sales") == "scheduler")
    used = {x["dataset"]: x for x in app.gate.ready_records()}
    check("the ready call is used by that batch only", used["fact_returns"]["used_by"] == rec["batch"] and not used["fact_returns"]["usable"])

    b = eng.trigger_gated(1)["batch"]
    r = app.ready({"dataset": "fact_returns", "by": "etl"})
    check("ready call while a batch waits is signalled at once (%s)" % r["next"], r["applied"] and
          app.gate.read(b)["pending"] == ["fact_sales"])
    app.gate.signal(b, "fact_sales", by="test")
    r = app.ready({"dataset": "fact_sales", "by": "etl late"})
    check("ready call while the batch builds is kept for now", not r["applied"])
    orig_sleep(5)
    app.gate.close(b, app.gate.signals(b)[0]["t"][:19], ["fact_returns", "fact_sales"])
    used = {x["dataset"]: x for x in app.gate.ready_records()}
    check("a ready call that arrived while the batch ran belongs to it (%s)" % used["fact_sales"].get("how"),
          used["fact_sales"]["used_by"] == b)

    RL.record_ready(tmp, cfg.rolling, "fact_returns", "etl")
    rp = os.path.join(tmp, "ready.json")
    with open(rp, encoding="utf-8") as f:
        d = json.load(f)
    d["fact_returns"]["t"] = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
    with open(rp, "w", encoding="utf-8") as f:
        json.dump(d, f)
    b = eng.trigger_gated(1)["batch"]
    sent = app.gate.replay(b)
    used = {x["dataset"]: x for x in app.gate.ready_records()}
    check("an old ready call expires and releases nothing", sent == [] and used["fact_returns"]["used_by"] == "expired"
          and sorted(app.gate.read(b)["pending"]) == ["fact_returns", "fact_sales"])
    app.gate.signal_pending(b, by="test")
    orig_sleep(5)
    return True


def _raises_cfg(fn):
    try:
        fn()
    except CF.ConfigError:
        return True
    return False


orig_sleep = time.sleep


def _raises(fn):
    try:
        fn()
    except E.Refused:
        return True
    return False


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", help="the environment's config file (required unless --target mock or --selftest)")
    ap.add_argument("--target", choices=("live", "mock"), default="live")
    ap.add_argument("--mock-rolling", action="store_true", help="with --target mock: two gated facts (rolling builds)")
    ap.add_argument("--catalog", default=None, help="catalog name (default: catalog.name from the config)")
    ap.add_argument("--arm", action="store_true", help="trigger incremental builds (default: watch and record only)")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--allow-full", action="store_true", help="allow full builds (also needs build.allow_full in the config)")
    ap.add_argument("--poll", type=int, default=10, help="seconds between aggregate polls while a build runs")
    ap.add_argument("--mock-every", type=int, default=120)
    ap.add_argument("--mock-late-days", type=int, default=0, help="mock: add a late day this many days back to every window")
    ap.add_argument("--local-every", type=int, default=300, help="live with no warehouse reader: a simulated load every N s")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(message)s")
        return selftest()
    import console as C
    try:
        cfg = C.load_config(a)
    except CF.ConfigError as e:
        print("config error:", e)
        return EXIT_FAIL
    apply_config(cfg)
    runs_dir = os.path.join(HERE, "runs", ("mock-rolling" if cfg.rolling["enabled"] else "mock") if a.target == "mock" else cfg.name, "auto")
    os.makedirs(runs_dir, exist_ok=True)
    log.setLevel(logging.DEBUG)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(os.path.join(runs_dir, "scheduler.log"), encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)
    other = take_lock(os.path.join(runs_dir, "scheduler.lock"))
    if other:
        log.error("another autorefresh is running (pid %s); refusing to start a second one", other)
        return EXIT_REFUSED
    try:
        sch = Scheduler(a, cfg)
        if a.arm and a.target == "live":
            import modelcheck as MC
            g = MC.gate(sch.app.eng, cfg, sch.runs_dir)
            if g:
                log.error("REFUSED to arm: %s", g)
                return EXIT_REFUSED
        return sch.run(once=a.once)
    except E.Refused as e:
        log.error("REFUSED: %s", e)
        return EXIT_REFUSED
    except KeyboardInterrupt:
        log.info("stopped (Ctrl+C)")
        return EXIT_OK
    except SystemExit as e:
        log.error("failed: %s", e)
        return EXIT_FAIL
    except Exception:  # noqa: BLE001
        log.exception("failed to run")
        return EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())

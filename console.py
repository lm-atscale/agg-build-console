"""Aggregate build console: trigger, watch and review aggregate builds (full, incremental or rolling) on one AtScale catalog. Local web app.

    python console.py --config my-env.yml          # read-only: watch, pre-build check, history. Trigger button locked.
    python console.py --config my-env.yml --arm    # trigger unlocked (still click + confirm + typed catalog name)
    python console.py --target mock                # simulated engine, no network: try the UI with no engine at all
    options: --port 8765  --poll 10  --catalog <name>  --no-browser  --credit-price 3.0 --currency EUR

Serves http://127.0.0.1:<port>/ only (loopback; other Host headers refused). Tokens stay in this process (engine.py).
Writes only under runs/<config name>/ (runs/mock/ for the mock): run_<time>.json per console-triggered build,
stmts_<batch>.json, checks_<time>.json.
Exit codes: 0 stopped normally, 1 failed to start, 3 refused by a safety rule.
"""
import argparse
import json
import mimetypes
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import traceback
import webbrowser
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import config as CF
import engine as E
import history as H
import modelcheck as MC
import rolling as RL
import warehouse as WH

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(HERE, "static")
PY = sys.executable
CONFIRM_TTL = 600        # s a pre-build check stays valid for a trigger
MAX_BUILD_S = 6 * 3600   # monitor gives up after this
PREFLIGHT_CACHE_S = 120  # Snowflake pre-build check is reused for this long unless refreshed


def now_utc():
    return datetime.now(timezone.utc)


def log(msg):
    print("%s %s" % (now_utc().strftime("%H:%M:%S"), msg), flush=True)


class App:
    def __init__(self, a, cfg):
        self.cfg = cfg
        self.target, self.poll = a.target, a.poll
        self.armed = bool(a.arm) if a.target == "live" else True   # the mock has nothing to protect
        self.allow_full = bool(getattr(a, "allow_full", False)) and bool(cfg.build["allow_full"])
        self.eng = E.make_engine(a.target, cfg, a.catalog)
        self.wh = WH.make_reader(cfg, self.eng, a.target)
        self.runs_dir = os.path.join(HERE, "runs", ("mock-rolling" if cfg.rolling["enabled"] else "mock") if a.target == "mock" else cfg.name)
        self.gate = RL.Gate(self.eng, self.runs_dir, cfg.rolling) if cfg.rolling["enabled"] else None
        self._gate = (0, None, None)
        os.makedirs(self.runs_dir, exist_ok=True)
        self.lock = threading.Lock()
        self.confirms = {}          # nonce -> (expiry, preflight)
        self.monitor = None         # dict for the console-triggered build being watched
        self.jobs = {}              # id -> background job (sums check, statements fetch)
        self._aggs = (0, None)
        self._pre = (0, None)
        self._inst = (0, None)

    # ---------------------------------------------------------------------------------------- reads
    def status(self):
        cat, err = None, None
        try:
            cat = self.eng.catalog()
        except (E.Refused, E.ApiError) as e:
            err = str(e)
        except Exception as e:  # noqa: BLE001
            err = "%s: %s" % (type(e).__name__, str(e)[:200])
        return {"target": self.target, "armed": self.armed, "host": self.eng.host_label, "version": self.eng.version(),
                "catalog": cat, "catalog_error": err, "server_utc": now_utc().isoformat(), "poll_s": self.poll,
                "snowflake": self.wh is not None, "grace": self.cfg.build["grace_overrides"], "alerts": H.ALERTS, "cost": H.COST,
                "profile": self.cfg.name, "catalog_name": self.eng.catalog_name, "timezone": self.cfg.schedule["timezone"],
                "fact": {k: self.cfg.fact[k] for k in ("table", "load_ts", "business_date", "grace_s")},
                "sums_configured": bool(self.cfg.sums_check["command"]), "allow_full": self.allow_full,
                "mode": self.cfg.build["mode"],
                "rolling": {k: self.cfg.rolling[k] for k in ("enabled", "wait_minutes", "late_after_minutes", "on_late", "main_dataset")}}

    def aggregates(self, max_age=3):
        t, v = self._aggs
        if v is None or time.time() - t > max_age:
            v = self.eng.aggregates()
            self._aggs = (time.time(), v)
        return v

    def instances(self, max_age=20):
        t, v = self._inst
        if v is None or time.time() - t > max_age:
            v = self.eng.instances()
            self._inst = (time.time(), v)
        return v

    def live(self, fresh=False):
        aggs = self.aggregates(max_age=0 if fresh else 3)
        busy = [a for a in aggs if a["status"] in E.BUSY]
        batches = sorted({a["batch"] for a in aggs if a.get("batch")}, key=lambda b: min(
            (a["start"] or "~") for a in aggs if a.get("batch") == b))
        cur = batches[-1] if batches else None
        with self.lock:
            mon = dict(self.monitor) if self.monitor else None
        if mon:
            mon.pop("timeline", None)
        gate = None
        if self.gate is not None and cur:
            try:
                gate = self.gate_state(cur, aggs=[a for a in aggs if a.get("batch") == cur], max_age=0 if fresh else 3)
            except Exception as e:  # noqa: BLE001
                gate = {"error": "%s: %s" % (type(e).__name__, str(e)[:200])}
        ready = [r for r in self.gate.ready_records() if r["usable"]] if self.gate is not None else []
        return {"aggregates": aggs, "building": bool(busy), "busy": [a["label"] for a in busy], "latest_batch": cur,
                "monitor": mon, "gate": gate, "ready_calls": ready, "server_utc": now_utc().isoformat()}

    def gate_state(self, bid, aggs=None, max_age=3):
        """The gate of a batch (rolling builds), cached for a few seconds. None for a batch that never gated."""
        t, b, v = self._gate
        if v is None or b != bid or time.time() - t > max_age:
            try:
                v = self.gate.read(bid, insts=aggs)
            except E.ApiError as e:
                if getattr(e, "code", None) == 404:
                    v = {"batch": bid, "datasets": [], "status": None, "gated": []}
                else:
                    raise
            self._gate = (time.time(), bid, v)
        return v if v.get("gated") else None

    def history(self):
        try:
            inst = self.instances()
        except Exception as e:  # noqa: BLE001
            inst, err = [], str(e)[:200]
        else:
            err = None
        h = H.build(self.target, self.runs_dir, inst)
        h["engine_error"] = err
        return h

    def last_batch(self):
        """Newest finished batch from the engine: (batch, start utc)."""
        inst = self.instances(max_age=5)
        by = {}
        for i in inst:   # failed batches built nothing, so they never move the watermark
            if i.get("batch") and i.get("start") and i.get("status") not in E.FAILED:
                by.setdefault(i["batch"], []).append(E.parse_ts(i["start"]))
        if not by:
            return None, None
        b = max(by, key=lambda k: min(by[k]))
        return b, min(by[b])

    def watermark(self):
        """Newest load stamp the last build saw. Recorded value if the evidence or a console run names the last batch,
        else estimated as the newest load stamp at or before that batch's first aggregate start."""
        b, start = self.last_batch()
        if not b:
            return {"value": None, "how": "no batch found on the engine"}
        h = H.build(self.target, self.runs_dir, [])
        rec = next((r for r in h["runs"] if r.get("batch") == b), None)
        if rec and rec.get("latest_load"):
            return {"value": rec["latest_load"], "how": "recorded by %s" % rec["source"], "batch": b, "batch_start": start.isoformat()}
        if self.wh is None:
            how = "no load stamp on this target (no warehouse reader)" if rec else "no record for batch %s" % b[:8]
            return {"value": None, "how": how, "batch": b, "batch_start": start.isoformat()}
        v = self.wh.load_before(start.strftime("%Y-%m-%d %H:%M:%S"))
        return {"value": v, "how": "estimated: newest load at or before batch start", "batch": b, "batch_start": start.isoformat()}

    def preflight(self, refresh=False, peek=False):
        t, v = self._pre
        if peek and (v is None or time.time() - t >= PREFLIGHT_CACHE_S):
            return {"can_trigger": False, "why_locked": "run the pre-build check first", "busy": None}
        if v is not None and not refresh and time.time() - t < PREFLIGHT_CACHE_S:
            out = dict(v)
        else:
            out = self._preflight()
            self._pre = (time.time(), dict(out))
        aggs = self.aggregates(max_age=0)
        out["busy"] = [a["label"] for a in aggs if a["status"] in E.BUSY]
        if self.gate is not None:
            cur = self.live().get("gate")
            if cur and cur.get("parked"):
                out["busy"] = out["busy"] or ["batch %s is waiting for data" % (cur.get("batch") or "")[:8]]
        out["can_trigger"] = self.armed and not out["busy"] and not out.get("error")
        if out["can_trigger"]:
            nonce = secrets.token_urlsafe(16)
            with self.lock:
                self.confirms = {k: v for k, v in self.confirms.items() if v[0] > time.time()}
                self.confirms[nonce] = (time.time() + CONFIRM_TTL, out)
            out["confirm"] = nonce
        out["why_locked"] = None if out["can_trigger"] else (
            "aggregates in progress: %s" % ", ".join(out["busy"]) if out["busy"] else
            out.get("error") or "trigger is locked: restart the console with --arm to unlock it")
        return out

    def _preflight(self):
        out = {"checked_utc": now_utc().isoformat(), "target": self.target}
        try:
            out["catalog"] = self.eng.catalog(refresh=True)
            if self.gate is not None:
                out["rolling"] = self._rolling_check()
            if self.target == "mock":
                today = date.today()
                days = [{"d": (today - timedelta(days=k)).isoformat(), "n": n} for k, n in ((3, 120), (1, 400), (0, 2_000_000))]
                out.update({"watermark": {"value": "(mock)", "how": "mock target"}, "latest_load": "(mock)", "days": days, "mock": True})
            elif self.wh is not None:
                wm = self.watermark()
                out["watermark"] = wm
                out["latest_load"] = self.wh.latest_load()
                out["days"] = self.wh.window(wm["value"]) if wm.get("value") else []
            else:
                out["watermark"] = self.watermark()
                out["latest_load"], out["days"] = None, []
                out["note"] = "no warehouse reader configured: no pre-build window check"
            days = out.get("days") or []
            if days:
                d0, d1 = days[0]["d"], days[-1]["d"]
                y = (date.today() - timedelta(days=1)).isoformat()
                out["window"] = {"from": d0, "to": d1, "days": (date.fromisoformat(d1) - date.fromisoformat(d0)).days + 1,
                                 "lines": sum(int(x["n"]) for x in days),
                                 "late_lines": sum(int(x["n"]) for x in days if x["d"] < y)}
                out["similar"] = self._similar(out["window"]["days"])
            else:
                out["window"] = None
        except Exception as e:  # noqa: BLE001
            out["error"] = "%s: %s" % (type(e).__name__, str(e)[:300])
        return out

    def _rolling_check(self):
        """rolling.enabled: the deployed model must flag the datasets the console signals; otherwise a gated batch builds
        at once and the console would wait for signals that do nothing."""
        ro = self.cfg.rolling
        gated = self.eng.gated_datasets()
        want = [n for n in [ro["main_dataset"]] + list(ro["datasets"]) if n]
        missing = [n for n in want if n not in gated]
        out = {"gated_datasets": gated, "configured": want, "wait_minutes": ro["wait_minutes"]}
        if not gated:
            raise E.Refused("rolling.enabled, but no dataset in the deployed model is readiness-gated: set is_readiness_gated: true "
                            "on the fact datasets (SML catalog version 1.9) and deploy with sml-cli 2026.12 or later, which keeps the flag")
        if missing:
            raise E.Refused("rolling: %s not readiness-gated in the deployed model (gated: %s)" % (", ".join(missing), ", ".join(gated)))
        return out

    def _similar(self, ndays):
        runs = [r for r in H.build(self.target, self.runs_dir, [])["runs"] if r.get("days_rewritten") and r.get("duration_s")]
        runs.sort(key=lambda r: abs(r["days_rewritten"] - ndays))
        return [{"source": r["source"], "days": r["days_rewritten"], "duration_s": r["duration_s"],
                 "gb": (r.get("statements") or {}).get("gb")} for r in runs[:3]]

    # ---------------------------------------------------------------------------------------- the trigger
    def trigger(self, body):
        nonce, typed = body.get("confirm"), (body.get("typed") or "").strip()
        with self.lock:
            entry = self.confirms.pop(nonce, None) if nonce else None
            if self.monitor and not self.monitor.get("done"):
                raise E.Refused("the console is already watching batch %s" % self.monitor.get("batch"))
        if not self.armed:
            raise E.Refused("trigger locked: restart the console with --arm")
        if not entry or entry[0] < time.time():
            raise E.Refused("no valid pre-build check: run the check again, then confirm within %d min" % (CONFIRM_TTL // 60))
        full = bool(body.get("full"))
        if full and not self.allow_full:
            raise E.Refused("full builds need build.allow_full: true in the config and --allow-full")
        want = ("FULL " if full else "") + self.eng.catalog_name
        if typed != want:
            raise E.Refused("type %s to confirm" % want)
        g = MC.gate(self.eng, self.cfg, self.runs_dir)
        if g:
            raise E.Refused(g)
        pre = entry[1]
        before = self.eng.aggregates()
        t0 = now_utc()
        log("TRIGGER %s build on %s catalog %s" % ("full" if full else "incremental", self.target, pre["catalog"]["name"]))
        gated = self.gate is not None and not full
        if full:
            r = self.eng.trigger_full(allowed=True)
        elif gated:
            r = self.eng.trigger_gated(self.cfg.rolling["wait_minutes"])
        else:
            r = self.eng.trigger_incremental()
        rec = {"target": self.target, "gated": gated, "wait_minutes": self.cfg.rolling["wait_minutes"] if gated else None, "catalog": pre["catalog"], "triggered_utc": t0.isoformat(), "batch": r.get("batch"),
               "build_type": "full" if full else "incremental",
               "latest_load_at_trigger": pre.get("latest_load"), "watermark_before": (pre.get("watermark") or {}).get("value"),
               "preflight": {k: pre.get(k) for k in ("window", "latest_load", "watermark", "checked_utc")},
               "before": {a["label"]: {"status": a["status"], "batch": a["batch"], "instance": a["instance"]} for a in before},
               "timeline": [], "done": False, "outcome": "running"}
        rec["file"] = os.path.join(self.runs_dir, "run_%s.json" % t0.strftime("%Y%m%d_%H%M%S"))
        self._save(rec)
        with self.lock:
            self.monitor = rec
        threading.Thread(target=self._watch, args=(rec,), daemon=True).start()
        return {"batch": rec["batch"], "triggered_utc": rec["triggered_utc"], "run_file": os.path.basename(rec["file"])}

    def _save(self, rec):
        tmp = rec["file"] + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({k: v for k, v in rec.items() if k != "file"}, f, indent=1, default=str)
        os.replace(tmp, rec["file"])

    def _watch(self, rec):
        t0, bid, seen = time.time(), rec["batch"], False
        try:
            while time.time() - t0 < MAX_BUILD_S:
                time.sleep(self.poll)
                aggs = self.aggregates(max_age=0)
                snap = {"t": now_utc().isoformat(), "aggs": [{k: a[k] for k in ("label", "status", "batch", "start", "end", "rows")} for a in aggs]}
                mine = [a for a in aggs if bid and a.get("batch") == bid]
                busy = [a for a in aggs if a["status"] in E.BUSY]
                seen = seen or bool(mine) or bool(busy)
                if rec.get("gated") and bid:
                    try:
                        g = self.gate_state(bid, aggs=mine, max_age=0)
                    except Exception:  # noqa: BLE001
                        g = None
                    if g and g.get("parked") and self.armed:
                        try:
                            for sig in self.gate.replay(bid, gate=g):
                                rec.setdefault("signals", []).append(sig)
                                log("SIGNAL %s on batch %s from a ready call%s" % (sig["dataset"], bid[:8], "" if sig["reached"] else " (reached nothing)"))
                                self._gate = (0, None, None)
                        except Exception as e:  # noqa: BLE001
                            log("ready replay failed: %s" % str(e)[:200])
                    if g:
                        snap["gate"] = {"status": g["status"], "pending": g["pending"], "waiting": g["waiting"], "released": g["released"]}
                        with self.lock:
                            rec["gate"] = g
                with self.lock:
                    rec["timeline"].append(snap)
                    rec["elapsed_s"] = round(time.time() - t0)
                    rec["progress"] = {"done": sum(1 for a in mine if a["status"] not in E.BUSY), "of": len(aggs), "busy": [a["label"] for a in busy]}
                if seen and not busy and time.time() - t0 > 15:
                    with self.lock:
                        rec["wall_s"] = round(time.time() - t0)
                        rec["after"] = {a["label"]: {"status": a["status"], "batch": a["batch"], "rows": a["rows"]} for a in aggs}
                        rec["failed"] = [a["label"] for a in aggs if a["status"] in E.FAILED]
                        rec["outcome"] = "failed aggregates" if rec["failed"] else "finished"
                        if rec.get("gated"):
                            g = rec.get("gate") or {}
                            rec["timed_out"] = g.get("timed_out") or []
                            try:
                                self.gate.close(bid, rec["triggered_utc"], g.get("gated"))
                            except Exception:  # noqa: BLE001
                                pass
                            if rec["failed"]:
                                rec["outcome"] = "batch failed (nothing went live)"
                            elif rec["timed_out"]:
                                rec["outcome"] = "finished on timeout (%s never signalled)" % ", ".join(rec["timed_out"])
                        rec["done"] = True
                    break
                if len(rec["timeline"]) % 6 == 0:
                    self._save(rec)
            else:
                with self.lock:
                    rec["outcome"], rec["done"] = "timeout", True
        except Exception as e:  # noqa: BLE001
            with self.lock:
                rec["outcome"], rec["done"], rec["error"] = "error", True, "%s: %s" % (type(e).__name__, str(e)[:300])
        rec["timeline"] = rec["timeline"][-400:]
        self._save(rec)
        self._inst = (0, None)
        log("build %s ended: %s in %s s" % (bid, rec["outcome"], rec.get("wall_s")))
        if self.wh is not None and bid:
            self.start_job("statements", self._fetch_statements, bid)

    def ready(self, body):
        """A load process says a gated dataset's data has landed. Recorded first (no --arm needed); if a gated batch is
        waiting for that dataset now and the console is armed, it is signalled at once, otherwise the batch waiting next
        (started by the scheduler or the console) uses it."""
        if self.gate is None:
            raise E.Refused("rolling builds are off (rolling.enabled in the config)")
        rec = RL.record_ready(self.runs_dir, self.cfg.rolling, str(body.get("dataset") or ""), body.get("by") or "ready call",
                              body.get("note"))
        log("READY call for %s by %s" % (rec["dataset"], rec["by"]))
        out = {"recorded": rec, "signals": [], "applied": False}
        if self.armed:
            cur = self.live(fresh=True).get("gate")
            if cur and cur.get("parked"):
                out["signals"] = self.gate.replay(cur["batch"])
                self._gate = (0, None, None)
                out["applied"] = any(x["dataset"] == rec["dataset"] for x in out["signals"])
        out["next"] = ("signalled to batch %s" % out["signals"][0]["batch"][:8] if out["applied"] else
                       "kept: the next gated batch uses it if it starts within %d min" % (self.gate.max_age_s // 60))
        return out

    def signal(self, body):
        """Mark a gated dataset ready (or every pending one: 'Build what is ready') in the batch that is waiting now.
        Changes state: the released aggregates start building. Needs --arm and the batch id the operator saw."""
        if self.gate is None:
            raise E.Refused("rolling builds are off (rolling.enabled in the config)")
        if not self.armed:
            raise E.Refused("signals are locked: restart the console with --arm")
        bid = str(body.get("batch") or "")
        cur = self.live().get("latest_batch")
        if not bid or bid != cur:
            raise E.Refused("the batch on screen is not the latest batch: reload and try again")
        if body.get("all"):
            res = self.gate.signal_pending(bid, by="console")
        else:
            res = [self.gate.signal(bid, str(body.get("dataset") or ""), by="console")]
        self._gate = (0, None, None)
        log("SIGNAL %s on batch %s: %s" % ("all pending" if body.get("all") else body.get("dataset"), bid[:8],
                                           ", ".join("%s%s" % (r["dataset"], "" if r["reached"] else " (reached nothing)") for r in res)))
        return {"signals": res}

    # ---------------------------------------------------------------------------------------- autorefresh.py ------
    def auto(self, hours=24):
        """What the scheduler (autorefresh.py, a separate process) wrote: state, loads it saw, decisions, gaps. Read-only."""
        d = os.path.join(self.runs_dir, "auto")
        cut = now_utc() - timedelta(hours=hours)

        def jl(name):
            out = []
            try:
                with open(os.path.join(d, name), encoding="utf-8") as f:
                    for line in f.readlines()[-3000:]:
                        try:
                            x = json.loads(line)
                        except ValueError:
                            continue
                        t = E.parse_ts(x.get("t") or x.get("commit_seen_utc"))
                        if t and t >= cut:
                            out.append(x)
            except OSError:
                pass
            return out
        try:
            with open(os.path.join(d, "state.json"), encoding="utf-8") as f:
                st = json.load(f)
        except (OSError, ValueError):
            st = None
        alive = None
        if st and st.get("pid"):
            try:
                import psutil
                alive = psutil.pid_exists(int(st["pid"])) and "python" in psutil.Process(int(st["pid"])).name().lower()
            except Exception:  # noqa: BLE001
                alive = None
        hb = E.parse_ts((st or {}).get("heartbeat_utc"))
        return {"state": st, "alive": alive, "heartbeat_age_s": round((now_utc() - hb).total_seconds()) if hb else None,
                "loads": jl("loads.jsonl"), "cycles": jl("cycles.jsonl"), "controls": {c: os.path.exists(os.path.join(d, c)) for c in ("PAUSE", "APPROVE", "STOP", "KEEP_WAITING")},
                "hours": hours, "server_utc": now_utc().isoformat()}

    def auto_control(self, action, reason=""):
        """Pause, resume or approve one held build: writes or removes a control file the scheduler reads. No engine call."""
        d = os.path.join(self.runs_dir, "auto")
        os.makedirs(d, exist_ok=True)
        f = {"pause": "PAUSE", "approve": "APPROVE", "resume": "PAUSE", "keep_waiting": "KEEP_WAITING"}.get(action)
        if not f:
            raise E.Refused("unknown action %s" % action)
        path = os.path.join(d, f)
        if action == "resume":
            if os.path.exists(path):
                os.remove(path)
        else:
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("%s %s from the console%s" % (now_utc().isoformat(), action, (": " + reason[:200]) if reason else ""))
        log("autorefresh control: %s" % action)
        return {"ok": True, "action": action}

    ROLE_NAMES = {"agg_creation_role": "Aggregate build", "system_query_role": "System",
                  "small_user_query_role": "Small interactive", "large_user_query_role": "Large interactive"}

    def warehouses(self, hours=24):
        """Query mapping (cached 10 min) and what the builds in the last hours actually used, per Snowflake warehouse:
        statements by type, busy seconds, GB read and estimated credits. Builds come from the run history; a build
        whose INSERTs ran on a warehouse other than today's Aggregate build mapping is flagged."""
        t, m = getattr(self, "_qm", (0, None))
        if m is None or time.time() - t > 600:
            try:
                m = {"connections": self.eng.query_mapping(), "error": None}
            except Exception as e:  # noqa: BLE001
                m = {"connections": [], "error": str(e)[:200]}
            self._qm = (time.time(), m)
        mapping = []
        for c in m["connections"]:
            for r in (c["roles"] or [None]):
                mapping.append({"query_type": self.ROLE_NAMES.get(r, r or "not mapped"), "role": r,
                                "connection": c["connection"], "warehouse": c["warehouse"]})
        order = list(self.ROLE_NAMES.values())
        mapping.sort(key=lambda x: (order.index(x["query_type"]) if x["query_type"] in order else 99, x["connection"] or ""))
        agg_wh = next((x["warehouse"] for x in mapping if x["role"] == "agg_creation_role"), None)
        cut = now_utc() - timedelta(hours=hours)
        usage, runs = {}, []
        for r in H.build(self.target, self.runs_dir, [])["runs"]:
            s = r.get("statements") or {}
            st = E.parse_ts(r.get("start"))
            if not s.get("list") or not st or st < cut:
                continue
            est = (s.get("estimate") or {}).get("warehouses") or {}
            per = {}
            for x in s["list"]:
                w = x.get("wh") or "?"
                p = per.setdefault(w, {"size": x.get("wh_size"), "types": {}, "gb": 0.0, "exec_s": 0.0, "queued_s": 0.0})
                ty = x.get("type") or "?"
                p["types"][ty] = p["types"].get(ty, 0) + 1
                p["gb"] += x.get("gb") or 0
                p["exec_s"] += x.get("exec_s") or 0
                p["queued_s"] = max(p["queued_s"], x.get("queued_s") or 0)
            insert_wh = sorted({x.get("wh") for x in s["list"] if x.get("type") == "INSERT" and x.get("wh")})
            whs = {}
            for w, p in per.items():
                e = est.get(w) or {}
                whs[w] = dict(p, gb=round(p["gb"], 1), exec_s=round(p["exec_s"], 1), busy_s=e.get("busy_s"),
                              credits=e.get("credits"), credits_if_resumed=e.get("credits_if_resumed"))
            runs.append({"source": r["source"], "batch": r.get("batch"), "start": r.get("start"), "insert_warehouses": insert_wh,
                         "off_mapping": bool(agg_wh and insert_wh and insert_wh != [agg_wh]), "warehouses": whs})
            for w, p in whs.items():
                u = usage.setdefault(w, {"warehouse": w, "size": p["size"], "builds": 0, "types": {}, "gb": 0.0, "exec_s": 0.0,
                                         "busy_s": 0.0, "credits": 0.0, "credits_if_resumed": 0.0, "max_queued_s": 0.0})
                u["builds"] += 1
                u["size"] = u["size"] or p["size"]
                for k, v in p["types"].items():
                    u["types"][k] = u["types"].get(k, 0) + v
                for k in ("gb", "exec_s", "busy_s", "credits", "credits_if_resumed"):
                    u[k] += p.get(k) or 0
                u["max_queued_s"] = max(u["max_queued_s"], p["queued_s"])
        for u in usage.values():
            for k in ("gb", "exec_s", "busy_s", "credits", "credits_if_resumed"):
                u[k] = round(u[k], 4 if "credit" in k else 1)
            u["mapped_as"] = sorted({x["query_type"] for x in mapping if x["warehouse"] == u["warehouse"]})
            u["connection"] = next((x["connection"] for x in mapping if x["warehouse"] == u["warehouse"]), None)
        return {"hours": hours, "mapping": mapping, "mapping_error": m["error"], "aggregate_build_warehouse": agg_wh,
                "usage": sorted(usage.values(), key=lambda u: -u["credits"]), "runs": runs, "checked_utc": now_utc().isoformat()}

    def _loads_from_log(self, hours):
        """Load stamps the scheduler recorded (runs/<name>/auto/loads.jsonl): lines, business-day range and late lines per
        stamp. Used when there is no warehouse reader, so a replay or a mock still shows the loads."""
        cut = now_utc() - timedelta(hours=hours)

        def t(x):
            for f in ("%Y-%m-%d %H:%M:%S.%f %z", "%Y-%m-%d %H:%M:%S %z"):
                try:
                    return datetime.strptime(x, f)
                except (TypeError, ValueError):
                    pass
            return None
        seen = {}
        try:
            with open(os.path.join(self.runs_dir, "auto", "loads.jsonl"), encoding="utf-8") as f:
                for line in f:
                    try:
                        x = json.loads(line)
                    except ValueError:
                        continue
                    for st in x.get("stamps") or []:
                        if st.get("ts") and "n" in st and t(st["ts"]):
                            seen[st["ts"]] = st
        except OSError:
            pass
        out = sorted((v for k, v in seen.items() if t(k) >= cut), key=lambda v: t(v["ts"]))
        return {"loads": out, "hours": hours, "source": "scheduler log", "checked_utc": now_utc().isoformat()}

    def load_history(self, hours=24):
        """Every fact-table load stamp in the last hours (needs a warehouse reader; bounded by the load stamp; cached 5 min)."""
        if self.wh is None:
            return self._loads_from_log(hours)
        t, v = getattr(self, "_lh", (0, None))
        if v is None or time.time() - t > 300 or v.get("hours") != hours:
            since = (datetime.now().astimezone() - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S.000 %z")
            v = {"loads": self.wh.loads_after(since, limit_days=max(1, hours // 24 + 1)), "hours": hours, "checked_utc": now_utc().isoformat()}
            self._lh = (time.time(), v)
        return v

    # ---------------------------------------------------------------------------------------- background jobs
    def start_job(self, kind, fn, *args):
        jid = "%s_%d" % (kind, int(time.time() * 1000))
        job = {"id": jid, "kind": kind, "status": "running", "started_utc": now_utc().isoformat(), "args": [str(a) for a in args]}
        with self.lock:
            if any(j["kind"] == kind and j["status"] == "running" for j in self.jobs.values()):
                raise E.Refused("a %s job is already running" % kind)
            self.jobs[jid] = job

        def run():
            try:
                job["result"] = fn(*args)
                job["status"] = "done"
            except Exception as e:  # noqa: BLE001
                job["status"], job["error"] = "error", "%s: %s" % (type(e).__name__, str(e)[:400])
            job["ended_utc"] = now_utc().isoformat()
        threading.Thread(target=run, daemon=True).start()
        return job

    def _fetch_statements(self, batch):
        """Write statements of one batch from Snowflake query history, restricted to that batch's aggregate tables."""
        if self.wh is None:
            raise E.Refused("statements come from warehouse query history: no warehouse reader configured")
        xs = [i for i in self.instances(max_age=0) if i.get("batch") == batch]
        if not xs:
            raise E.Refused("batch %s has no instances on the engine" % batch)
        st = [E.parse_ts(x["start"]) for x in xs if x.get("start")]
        en = [E.parse_ts(x["end"]) for x in xs if x.get("end")]
        f = (min(st) - timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:%S")
        t = ((max(en) if en else now_utc()) + timedelta(minutes=3)).strftime("%Y-%m-%d %H:%M:%S")
        pfx = sorted({m.group(1) for x in xs for m in [re.match(r"as_agg_([0-9a-f]{8})_", x.get("table") or "")] if m})
        stm = self.wh.statements(f, t, pfx)
        with open(os.path.join(self.runs_dir, "stmts_%s.json" % batch), "w", encoding="utf-8") as fh:
            json.dump(stm, fh, indent=1)
        return {"statements": len(stm), "from": f, "to": t, "tables": len(pfx)}

    def _sums(self, since_day):
        """Run the configured sums check (sums_check.command) for business days from since_day. It prints one line per
        check, "<check> PASS ..." or "<check> FAIL ..."; the exit code must be 0 for a pass."""
        sc = self.cfg.sums_check
        if not sc["command"]:
            raise E.Refused("no sums check configured (sums_check.command in the config)")
        cat = self.eng.catalog()["name"]
        latest = self.wh.latest_load() if self.wh is not None else None   # tells whether a load landed after the build
        base = os.path.dirname(self.cfg["_path"]) if self.cfg.get("_path") else HERE
        sub = {"python": PY, "catalog": cat, "since_day": since_day, "config": self.cfg.get("_path") or ""}
        cmd = [x.format(**sub) for x in sc["command"]]
        cwd = os.path.normpath(os.path.join(base, sc["cwd"])) if sc["cwd"] else base
        r = subprocess.run(cmd, capture_output=True, text=True, env=dict(os.environ, PYTHONIOENCODING="utf-8"), cwd=cwd,
                           timeout=int(sc["timeout_s"]), encoding="utf-8", errors="replace")
        lines = [l for l in r.stdout.splitlines() if re.match(r"^\S+\s+(PASS|FAIL)\b", l) or l.startswith("saved")]
        res = {"exit": r.returncode, "lines": lines, "stderr_tail": r.stderr[-400:], "since_day": since_day, "catalog": cat,
               "checked_utc": now_utc().isoformat(), "latest_load_at_check": latest}
        with open(os.path.join(self.runs_dir, "checks_%s.json" % now_utc().strftime("%Y%m%d_%H%M%S")), "w", encoding="utf-8") as fh:
            json.dump(res, fh, indent=1)
        return res


# -------------------------------------------------------------------------------------------- HTTP
def make_handler(app, port):
    allowed_hosts = {"127.0.0.1:%d" % port, "localhost:%d" % port}

    class H(BaseHTTPRequestHandler):
        server_version = "incr-console/1"

        def log_message(self, fmt, *args):  # request lines only; no headers, no bodies
            if "/api/live" not in (args[0] if args else ""):
                sys.stderr.write("%s %s\n" % (now_utc().strftime("%H:%M:%S"), fmt % args))

        def _send(self, code, obj=None, raw=None, ctype="application/json"):
            data = raw if raw is not None else json.dumps(obj, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _guard(self):
            if self.headers.get("Host") not in allowed_hosts:
                self._send(403, {"error": "bad Host header"})
                return False
            return True

        def do_GET(self):
            if not self._guard():
                return
            p = self.path.split("?")[0]
            q = self.path.split("?", 1)[1] if "?" in self.path else ""
            try:
                if p == "/" or p.startswith("/static/"):
                    f = os.path.normpath(os.path.join(STATIC, "index.html" if p == "/" else p[len("/static/"):]))
                    if not f.startswith(STATIC) or not os.path.isfile(f):
                        return self._send(404, {"error": "not found"})
                    return self._send(200, raw=open(f, "rb").read(), ctype=mimetypes.guess_type(f)[0] or "application/octet-stream")
                if p == "/api/status":
                    return self._send(200, app.status())
                if p == "/api/live":
                    return self._send(200, app.live())
                if p == "/api/history":
                    return self._send(200, app.history())
                if p == "/api/preflight":
                    return self._send(200, app.preflight(refresh="refresh=1" in q, peek="peek=1" in q))
                if p == "/api/auto":
                    h = int((q.split("hours=")[1].split("&")[0]) if "hours=" in q else 24)
                    return self._send(200, app.auto(max(1, min(h, 168))))
                if p == "/api/loads":
                    h = int((q.split("hours=")[1].split("&")[0]) if "hours=" in q else 24)
                    return self._send(200, app.load_history(max(1, min(h, 168))))
                if p == "/api/warehouses":
                    h = int((q.split("hours=")[1].split("&")[0]) if "hours=" in q else 24)
                    return self._send(200, app.warehouses(max(1, min(h, 168))))
                if p == "/api/jobs":
                    with app.lock:
                        return self._send(200, sorted(app.jobs.values(), key=lambda j: j["started_utc"], reverse=True)[:20])
                if p == "/api/ready":
                    return self._send(200, app.gate.ready_records() if app.gate is not None else [])
                if p == "/api/monitor":
                    with app.lock:
                        return self._send(200, {k: v for k, v in (app.monitor or {}).items() if k != "file"})
                return self._send(404, {"error": "not found"})
            except E.Refused as e:
                return self._send(409, {"error": str(e), "refused": True})
            except Exception as e:  # noqa: BLE001
                traceback.print_exc()
                return self._send(500, {"error": "%s: %s" % (type(e).__name__, str(e)[:300])})

        def do_POST(self):
            if not self._guard():
                return
            if self.headers.get("X-Console") != "1" or "application/json" not in (self.headers.get("Content-Type") or ""):
                return self._send(403, {"error": "missing console header"})
            n = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(n) or b"{}") if n < 100000 else {}
                p = self.path.split("?")[0]
                if p == "/api/trigger":
                    return self._send(200, app.trigger(body))
                if p == "/api/signal":
                    return self._send(200, app.signal(body))
                if p == "/api/ready":
                    return self._send(200, app.ready(body))
                if p == "/api/auto/control":
                    return self._send(200, app.auto_control(str(body.get("action") or ""), str(body.get("reason") or "")))
                if p == "/api/statements":
                    b = str(body.get("batch") or "")
                    if len(b) != 36:
                        raise E.Refused("give a batch id")
                    return self._send(200, app.start_job("statements", app._fetch_statements, b))
                if p == "/api/sums":
                    d = str(body.get("since_day") or (date.today() - timedelta(days=2)).isoformat())
                    date.fromisoformat(d)
                    if app.target == "mock":
                        raise E.Refused("sums check needs a real engine")
                    if not app.cfg.sums_check["command"]:
                        raise E.Refused("no sums check configured (sums_check.command in the config)")
                    return self._send(200, app.start_job("sums", app._sums, d))
                return self._send(404, {"error": "not found"})
            except E.Refused as e:
                log("REFUSED %s: %s" % (self.path, e))
                return self._send(409, {"error": str(e), "refused": True})
            except Exception as e:  # noqa: BLE001
                traceback.print_exc()
                return self._send(500, {"error": "%s: %s" % (type(e).__name__, str(e)[:300])})

    return H


def load_config(a):
    """The config for this run: the file for --target live, the built-in mock settings (or the file if given) for mock."""
    if a.config:
        return CF.load(a.config)
    if a.target == "mock":
        return CF.mock(rolling=bool(getattr(a, "mock_rolling", False)))
    raise CF.ConfigError("--config is required for --target live (copy config.example.yml)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", help="the environment's config file (required unless --target mock)")
    ap.add_argument("--target", choices=("live", "mock"), default="live")
    ap.add_argument("--mock-rolling", action="store_true", help="with --target mock: two gated facts (rolling builds)")
    ap.add_argument("--catalog", default=None, help="catalog name (default: catalog.name from the config)")
    ap.add_argument("--arm", action="store_true", help="unlock the trigger button")
    ap.add_argument("--allow-full", action="store_true", help="offer full builds too (also needs build.allow_full in the config)")
    ap.add_argument("--check-model", action="store_true", help="show how the model's aggregates are built, confirm it, then exit")
    ap.add_argument("--ready", metavar="DATASET", help="record that DATASET's load has landed (rolling builds), then exit; "
                    "a waiting or the next gated batch uses it. Needs no running console and no engine")
    ap.add_argument("--by", default="ready call", help="with --ready: who says so, e.g. the load job's name")
    ap.add_argument("--note", default=None, help="with --ready: free text kept with the record, e.g. the load id")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--poll", type=int, default=10, help="seconds between aggregate polls while a build runs")
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--credit-price", type=float, default=None,
                    help="price per Snowflake credit, to show estimated build cost in money (credits only if omitted)")
    ap.add_argument("--currency", default="", help="label for --credit-price, e.g. EUR")
    a = ap.parse_args()
    H.COST["price"], H.COST["currency"] = a.credit_price, a.currency
    if a.ready:
        try:
            cfg = load_config(a)
            if not cfg.rolling["enabled"]:
                raise E.Refused("rolling builds are off (rolling.enabled in the config)")
            runs = os.path.join(HERE, "runs", ("mock-rolling" if cfg.rolling["enabled"] else "mock") if a.target == "mock" else cfg.name)
            r = RL.record_ready(runs, cfg.rolling, a.ready, a.by, a.note)
            print("recorded: %s ready at %s (by %s)%s" % (r["dataset"], r["t"], r["by"],
                  "; replaces an unused record from %s" % r["replaced"] if r.get("replaced") else ""))
            return 0
        except E.Refused as e:
            print("REFUSED:", e)
            return 3
        except CF.ConfigError as e:
            print("config error:", e)
            return 1
    try:
        cfg = load_config(a)
        app = App(a, cfg)
        cat = app.eng.catalog()
        if a.check_model:
            return MC.interactive(app.eng, cfg, app.runs_dir)
        if a.arm and a.target == "live":
            g = MC.gate(app.eng, cfg, app.runs_dir)
            if g:
                print("REFUSED to arm:", g)
                return 3
    except E.Refused as e:
        print("REFUSED:", e)
        return 3
    except CF.ConfigError as e:
        print("config error:", e)
        return 1
    except Exception as e:  # noqa: BLE001
        print("failed to start: %s: %s" % (type(e).__name__, str(e)[:300]))
        return 1
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), make_handler(app, a.port))
    url = "http://127.0.0.1:%d/" % a.port
    log("console for %s (%s), catalog %s (%s), trigger %s: %s" % (cfg.name, a.target, cat["name"], cat["id"], "ARMED" if app.armed else "locked", url))
    if not a.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

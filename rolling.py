"""Rolling aggregate builds: one gated batch, read and signalled. Shared by the console and the scheduler.

A gated batch (isDataReady=true) waits until each readiness-gated dataset in it is signalled ready, or until its
waitReadyTime runs out; then it builds what is left. What this module relies on, tested on an AtScale engine:
  - a signal reaches only a batch that is already waiting; a signal sent earlier is not kept for later;
  - a released aggregate builds at once but sits at "done" until the whole batch ends, then all go live together;
  - one failed aggregate fails the whole batch at the end: nothing in it goes live;
  - after the timeout the engine reports every dataset Ready from ApiCall, as if signalled, so this module keeps its own
    log of the signals the console and the scheduler sent (runs/<name>/signals.jsonl) and reports the rest as timed out;
  - a dataset whose aggregates are all blocked is left out of the gate.
Ready calls: because a signal sent early is lost, a load process does not signal the engine itself. It records "this dataset
is ready" with the console (POST /api/ready, or python console.py --ready <dataset>). A record is used by the batch that is
waiting when it arrives, or else by the next gated batch to start, which replays it as a signal; one record releases one
batch. A record older than rolling.ready_max_age_minutes when a batch could use it is expired, so an old load never
releases a later batch before its own load.
Writes: runs/<name>/signals.jsonl (one line per signal or ready call), runs/<name>/ready.json (the ready records).
Engine calls: GET and POST under /v1/dataset-readiness.
"""
import json
import os
import time
from datetime import datetime, timezone

try:
    import msvcrt
except ImportError:      # not Windows
    msvcrt = None
try:
    import fcntl
except ImportError:      # Windows
    fcntl = None

import engine as E

READY = {"Ready", "AlwaysReady"}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def ready_names(rolling):
    """The gated datasets the config names: the only ones a ready call may mark."""
    return sorted(set(rolling.get("datasets") or {}) | ({rolling["main_dataset"]} if rolling.get("main_dataset") else set()))


class _FileLock:
    """Serialises ready.json updates between the console and the scheduler (two processes)."""
    def __init__(self, path):
        self.path = path + ".lock"

    def __enter__(self):
        self.f = open(self.path, "a+b")
        if msvcrt:
            for _ in range(200):
                try:
                    self.f.seek(0)
                    msvcrt.locking(self.f.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)
        elif fcntl:
            fcntl.flock(self.f.fileno(), fcntl.LOCK_EX)
        return self

    def __exit__(self, *exc):
        try:
            if msvcrt:
                self.f.seek(0)
                msvcrt.locking(self.f.fileno(), msvcrt.LK_UNLCK, 1)
            elif fcntl:
                fcntl.flock(self.f.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        self.f.close()


def _load_ready(path):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_ready(path, d):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, indent=1)
    os.replace(tmp, path)


def _age_s(t):
    try:
        return (datetime.now(timezone.utc) - datetime.fromisoformat(t)).total_seconds()
    except (TypeError, ValueError):
        return float("inf")


def record_ready(runs_dir, rolling, name, by, note=None):
    """Record that a gated dataset's load has landed. Needs no engine: a waiting or the next gated batch uses it.
    Replaces an unused record for the same dataset. Returns the record."""
    names = ready_names(rolling)
    if name not in names:
        raise E.Refused("%s is not a gated dataset in the config (rolling.main_dataset or rolling.datasets: %s)"
                        % (name or "(none)", ", ".join(names) or "none"))
    os.makedirs(runs_dir, exist_ok=True)
    path = os.path.join(runs_dir, "ready.json")
    rec = {"t": now_iso(), "by": str(by or "ready call")[:80], "note": (str(note)[:200] if note else None), "used_by": None}
    with _FileLock(path):
        d = _load_ready(path)
        old = d.get(name)
        if old and not old.get("used_by"):
            rec["replaced"] = old.get("t")
        d[name] = rec
        _save_ready(path, d)
    with open(os.path.join(runs_dir, "signals.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps({"t": rec["t"], "kind": "ready_call", "dataset": name, "by": rec["by"], "note": rec["note"]}) + "\n")
    return dict(rec, dataset=name)


class Gate:
    def __init__(self, eng, runs_dir, rolling=None):
        self.eng = eng
        self.path = os.path.join(runs_dir, "signals.jsonl")
        self.ready_path = os.path.join(runs_dir, "ready.json")
        ro = rolling or {}
        self.max_age_s = float(ro.get("ready_max_age_minutes") or ro.get("wait_minutes") or 60) * 60

    # -- the console's own record of signals ------------------------------------------------------------------------
    def signals(self, bid):
        out = []
        try:
            with open(self.path, encoding="utf-8") as f:
                for line in f.readlines()[-5000:]:
                    try:
                        s = json.loads(line)
                    except ValueError:
                        continue
                    if s.get("batch") == bid:
                        out.append(s)
        except OSError:
            pass
        return out

    def _log(self, rec):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, default=str) + "\n")

    # -- read -------------------------------------------------------------------------------------------------------
    def read(self, bid, insts=None):
        """The batch's gate with our own view added: for each gated dataset, whether we signalled it and who did; which
        were released by the timeout; failed instances (one failure fails the batch)."""
        g = self.eng.readiness(bid)
        ours = {}
        for s in self.signals(bid):
            if s.get("reached"):
                ours.setdefault(s["dataset"], s)
        ended = g["status"] in E.ENDED
        for d in g["datasets"]:
            d["gated"] = d.get("source") != "Immutable" and d.get("status") != "AlwaysReady"
            mine = ours.get(d["name"])
            d["signalled_by"] = mine.get("by") if mine else None
            d["signalled_utc"] = mine.get("t") if mine else None
            # after a timeout the engine says Ready/ApiCall for datasets nobody signalled: trust our log, not that status
            d["timed_out"] = bool(d["gated"] and not mine and d.get("status") == "Ready" and (ended or g["waiting"] == 0))
            d["ready"] = d.get("status") in READY and (not d["gated"] or bool(mine) or d["timed_out"])
        g["gated"] = [d["name"] for d in g["datasets"] if d["gated"]]
        g["pending"] = [d["name"] for d in g["datasets"] if d["gated"] and d.get("status") == "NotReady"]
        g["timed_out"] = [d["name"] for d in g["datasets"] if d["timed_out"]]
        g["parked"] = g["status"] == "waitingforreadiness"
        g["ended"] = ended
        if insts is None:
            try:
                insts = self.eng.batch_instances(bid)
            except Exception:  # noqa: BLE001
                insts = []
        g["failed"] = sorted({x["label"] for x in insts if x["status"] in E.FAILED})
        # the engine's aggregatesWaiting/aggregatesReleased do not always match the batch's instances (an aggregate left out
        # of the batch can count as released), so the console shows counts from the instances themselves
        g["inst_waiting"] = sum(1 for x in insts if x["status"] == "new")
        g["inst_started"] = sum(1 for x in insts if x["status"] != "new")
        g["built_waiting"] = sorted({x["label"] for x in insts if x["status"] == "done"})
        g["checked_utc"] = now_iso()
        return g

    # -- signal (changes state: released aggregates start building) ---------------------------------------------------
    def signal(self, bid, name, by, gate=None):
        """Signal one gated dataset of this batch, by name. Refuses unless the batch is waiting and lists the dataset as
        NotReady (a signal sent to nothing is lost). Returns {dataset, reached, batches, warning}."""
        g = gate or self.read(bid)
        if not g["parked"]:
            raise E.Refused("batch %s is not waiting for data (status %s)" % (bid[:8], g["status"]))
        d = next((x for x in g["datasets"] if x["name"] == name), None)
        if d is None or not d["gated"]:
            raise E.Refused("%s is not a gated dataset of batch %s (gate: %s)" % (name, bid[:8], ", ".join(g["gated"]) or "none"))
        if d.get("status") != "NotReady":
            raise E.Refused("%s is already %s" % (name, d.get("status")))
        hit = self.eng.signal(d["id"])
        rec = {"t": now_iso(), "batch": bid, "dataset": name, "dataset_id": d["id"], "by": by, "reached": bid in hit,
               "batches": hit}
        if bid not in hit:
            rec["warning"] = "the signal reached no waiting batch (batch ended or moved on)"
        self._log(rec)
        return rec

    def signal_pending(self, bid, by):
        """Build what is ready: signal every gated dataset still NotReady."""
        g = self.read(bid)
        return [self.signal(bid, n, by, gate=g) for n in g["pending"]]

    # -- ready calls ------------------------------------------------------------------------------------------------
    def ready_records(self):
        """Every dataset's latest ready record, with its age and whether a batch can still use it."""
        out = []
        for name, r in sorted(_load_ready(self.ready_path).items()):
            age = _age_s(r.get("t"))
            out.append(dict(r, dataset=name, age_s=round(age) if age != float("inf") else None,
                            usable=not r.get("used_by") and age <= self.max_age_s))
        return out

    def replay(self, bid, gate=None):
        """Use the unused ready records on this batch while it waits: signal each dataset it lists as NotReady; mark a
        record for a dataset it already has as used; expire records past the age limit. Updates gate in place, so a
        caller does not signal the same dataset again. Returns the signals sent."""
        if not os.path.exists(self.ready_path):
            return []
        g = gate or self.read(bid)
        if not g["parked"]:
            return []
        sent = []
        with _FileLock(self.ready_path):
            d = _load_ready(self.ready_path)
            changed = False
            for name, r in d.items():
                if r.get("used_by"):
                    continue
                ds = next((x for x in g["datasets"] if x["name"] == name and x.get("gated")), None)
                if ds is None:
                    continue                      # not in this batch's gate: leave it for a batch that has it
                if _age_s(r.get("t")) > self.max_age_s:
                    r.update(used_by="expired", used_utc=now_iso())
                    changed = True
                    self._log({"t": now_iso(), "kind": "ready_expired", "dataset": name, "ready_utc": r.get("t"), "batch": bid})
                    continue
                if ds.get("status") != "NotReady":
                    r.update(used_by=bid, used_utc=now_iso(), how="dataset already ready in the batch")
                    changed = True
                    continue
                try:
                    sig = self.signal(bid, name, by="%s (ready call)" % r.get("by"), gate=g)
                except E.Refused:
                    continue
                sig["ready_utc"] = r.get("t")
                r.update(used_by=bid, used_utc=now_iso(), how="signalled" if sig["reached"] else "signal reached nothing")
                changed = True
                sent.append(sig)
                ds["status"] = "Ready"
                if name in g["pending"]:
                    g["pending"].remove(name)
            if changed:
                _save_ready(self.ready_path, d)
        return sent

    def close(self, bid, started_utc, gated):
        """The batch ended. A record that arrived while it ran belongs to it (its data was signalled another way or read
        by it), so mark it used rather than let it release the next batch early."""
        if not os.path.exists(self.ready_path):
            return
        with _FileLock(self.ready_path):
            d = _load_ready(self.ready_path)
            changed = False
            for name, r in d.items():
                if not r.get("used_by") and name in (gated or []) and str(r.get("t") or "") >= str(started_utc or ""):
                    r.update(used_by=bid, used_utc=now_iso(), how="arrived while the batch ran")
                    changed = True
            if changed:
                _save_ready(self.ready_path, d)

"""Rolling aggregate builds: one gated batch, read and signalled. Shared by the console and the scheduler.

A gated batch (isDataReady=true) waits until each readiness-gated dataset in it is signalled ready, or until its
waitReadyTime runs out; then it builds what is left. What this module relies on, tested on an AtScale engine:
  - a signal reaches only a batch that is already waiting; a signal sent earlier is not kept for later;
  - a released aggregate builds at once but sits at "done" until the whole batch ends, then all go live together;
  - one failed aggregate fails the whole batch at the end: nothing in it goes live;
  - after the timeout the engine reports every dataset Ready from ApiCall, as if signalled, so this module keeps its own
    log of the signals the console and the scheduler sent (runs/<name>/signals.jsonl) and reports the rest as timed out;
  - a dataset whose aggregates are all blocked is left out of the gate.
Writes: runs/<name>/signals.jsonl (one line per signal). Engine calls: GET and POST under /v1/dataset-readiness.
"""
import json
import os
from datetime import datetime, timezone

import engine as E

READY = {"Ready", "AlwaysReady"}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


class Gate:
    def __init__(self, eng, runs_dir):
        self.eng = eng
        self.path = os.path.join(runs_dir, "signals.jsonl")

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

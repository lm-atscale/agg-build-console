"""Read from the model how its aggregates are built, and have a person confirm it before anything can trigger.

    python console.py --config my-env.yml --check-model      # show what the model says, ask, record the answer

The model export (GET /v1/catalogs/{id}/export) shows, per dataset: the incremental indicator, its grace period, the
aggregate partition column, and whether the dataset is immutable. GET /v1/aggregates shows which aggregates the engine
will build incrementally. From those the build type follows:
  no dataset with an incremental indicator        -> full     (every build rebuilds every aggregate)
  an indicator with an aggregate partition column -> partition (rewrite from the oldest late day)
  an indicator without a partition column         -> append   (add the new rows)
Whether partition mode is switched on (setting aggregate.incrementalUpdate.partition.enabled) is not in the export,
so the person is asked.

The answer is written to runs/<name>/model_confirmed.json with a fingerprint of those settings. --arm is refused
while there is no confirmation, when the confirmed type differs from build.mode, or when the model has changed since.
"""
import hashlib
import json
import os
from datetime import datetime, timezone

import engine as E


def _datasets(exp):
    ds = exp.get("data-sets") or {}
    ds = ds.get("data-set", ds) if isinstance(ds, dict) else ds
    return ds if isinstance(ds, list) else [ds]


def profile(eng):
    """What the model says about incremental builds. Read-only: one export and the aggregate list."""
    cat = eng.catalog()
    if eng.target == "mock":
        sets = [{"dataset": "fact_sales", "immutable": False, "incremental": True, "grace_s": 3600, "partition_column": "SALE_DAY"},
                {"dataset": "dim_store", "immutable": True, "incremental": False, "grace_s": None, "partition_column": None}]
    else:
        exp = eng.call("GET", "/v1/catalogs/%s/export" % cat["id"], timeout=180)
        sets = []
        for d in _datasets(exp):
            ph, lg = d.get("physical") or {}, d.get("logical") or {}
            ii = lg.get("incremental-indicator") or None
            sets.append({"dataset": d.get("name"), "immutable": bool(ph.get("immutable")), "incremental": bool(ii),
                         "gated": bool(ph.get("is-readiness-gated")),
                         "grace_s": (ii or {}).get("grace-period"),
                         "partition_column": ((ii or {}).get("agg-partition") or {}).get("column")})
    aggs = eng.aggregates()
    facts = [s for s in sets if s["incremental"]]
    mode = "full" if not facts else ("partition" if any(s["partition_column"] for s in facts) else "append")
    p = {"catalog": cat["name"], "catalog_id": cat["id"], "model": cat.get("model"), "datasets": sorted(sets, key=lambda s: s["dataset"] or ""),
         "aggregates_incremental": sorted(a["label"] for a in aggs if a.get("incremental")),
         "aggregates_full": sorted(a["label"] for a in aggs if a.get("incremental") is False),
         "detected_mode": mode, "gated": sorted(s["dataset"] for s in sets if s.get("gated"))}
    # gated datasets join the fingerprint only when there are any, so confirmations made before rolling support still hold
    fp = {k: p[k] for k in ("catalog_id", "detected_mode")}
    fp["datasets"] = [{k: v for k, v in x.items() if k != "gated"} for x in p["datasets"]]
    if p["gated"]:
        fp["gated"] = p["gated"]
    p["fingerprint"] = hashlib.sha256(json.dumps(fp, sort_keys=True).encode()).hexdigest()[:16]
    return p


def warnings(p, cfg):
    out = []
    if p["detected_mode"] != cfg.build["mode"]:
        out.append("the model says %s builds but the config says build.mode: %s" % (p["detected_mode"], cfg.build["mode"]))
    mutable = [s["dataset"] for s in p["datasets"] if not s["incremental"] and not s["immutable"]]
    if mutable and p["detected_mode"] != "full":
        out.append("not immutable: %s. Aggregates that join these are rebuilt in full every time" % ", ".join(mutable))
    if p["aggregates_full"] and p["detected_mode"] != "full":
        out.append("the engine will NOT build these incrementally: %s" % ", ".join(p["aggregates_full"]))
    ro = cfg.rolling
    if ro["enabled"] and not p["gated"]:
        out.append("rolling.enabled, but no dataset is readiness-gated in the deployed model: gated batches would build at once "
                   "(set is_readiness_gated: true, SML catalog 1.9, deploy with sml-cli 2026.12 or later)")
    elif ro["enabled"]:
        want = [n for n in [ro["main_dataset"]] + list(ro["datasets"]) if n]
        miss = [n for n in want if n not in p["gated"]]
        if miss:
            out.append("rolling: %s not readiness-gated in the deployed model" % ", ".join(miss))
    elif p["gated"]:
        out.append("readiness-gated datasets (%s) but rolling.enabled is false: the console starts ordinary batches, which do not wait"
                   % ", ".join(p["gated"]))
    for s in p["datasets"]:
        if s["incremental"] and s["grace_s"] is not None and s["grace_s"] < 3600:
            out.append("%s has a grace period of %s s: shorter than one hourly load" % (s["dataset"], s["grace_s"]))
    return out


def path(runs_dir):
    return os.path.join(runs_dir, "model_confirmed.json")


def read(runs_dir):
    try:
        with open(path(runs_dir), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def gate(eng, cfg, runs_dir, p=None):
    """None if triggering may go ahead, else the reason it may not."""
    if eng.target == "mock":
        return None
    c = read(runs_dir)
    if not c:
        return "the build type is not confirmed: run console.py --config <file> --check-model first"
    p = p or profile(eng)
    if c.get("catalog_id") != p["catalog_id"]:
        return "the confirmation is for another catalog: run --check-model again"
    if c.get("fingerprint") != p["fingerprint"]:
        return "the model's incremental settings changed since %s: run --check-model again" % c.get("confirmed_utc")
    if c.get("mode") != cfg.build["mode"]:
        return "confirmed build type %s differs from build.mode %s" % (c.get("mode"), cfg.build["mode"])
    return None


def interactive(eng, cfg, runs_dir, ask=input):
    """Show the profile, ask the person to confirm, record it. Returns an exit code (0 confirmed, 3 not)."""
    p = profile(eng)
    print("\nCatalog %s (%s), model %s" % (p["catalog"], p["catalog_id"], p["model"]))
    print("\n%-34s %-11s %-10s %-9s %-6s %s" % ("dataset", "incremental", "grace s", "immutable", "gated", "partition column"))
    for s in p["datasets"]:
        print("%-34s %-11s %-10s %-9s %-6s %s" % (s["dataset"], "yes" if s["incremental"] else "-", s["grace_s"] or "-",
                                                 "yes" if s["immutable"] else "no", "yes" if s.get("gated") else "-",
                                                 s["partition_column"] or "-"))
    print("\nAggregates built incrementally: %d   rebuilt in full: %d" % (len(p["aggregates_incremental"]), len(p["aggregates_full"])))
    print("\nThe model says: %s builds.   The config says: build.mode %s." % (p["detected_mode"].upper(), cfg.build["mode"]))
    w = warnings(p, cfg)
    for x in w:
        print("  ! " + x)
    if p["detected_mode"] != cfg.build["mode"]:
        print("\nNot confirmed: change build.mode or the model so they agree, then run this again.")
        return 3
    if p["detected_mode"] == "partition":
        a = ask("\nIs the setting aggregate.incrementalUpdate.partition.enabled ON for this model (Design Center, then Apply Settings)? yes/no: ")
        if a.strip().lower() != "yes":
            print("Not confirmed: without the setting, builds append instead of rewriting days. Set it, or use build.mode append.")
            return 3
    want = "%s %s" % (p["catalog"], p["detected_mode"])
    a = ask("\nThese builds are %s. To confirm, type: %s\n> " % (p["detected_mode"].upper(), want))
    if a.strip() != want:
        print("Not confirmed.")
        return 3
    os.makedirs(runs_dir, exist_ok=True)
    rec = {"catalog": p["catalog"], "catalog_id": p["catalog_id"], "mode": p["detected_mode"], "fingerprint": p["fingerprint"],
           "confirmed_utc": datetime.now(timezone.utc).isoformat(), "warnings": w, "profile": p}
    with open(path(runs_dir), "w", encoding="utf-8") as f:
        json.dump(rec, f, indent=1)
    print("Confirmed and recorded in %s" % path(runs_dir))
    return 0

"""AtScale engine access for the incremental build console: catalog guard, aggregates, instances, trigger.

Settings come from a config file (config.py). Tokens are read in-process from the environment variable the config
names (Windows: the user's registry value first, so a fresh variable works without a new shell), sent only in the
Authorization header, never stored in a file, logged, returned to the browser or put on a command line.

Targets:  live  the engine in the config
          mock  no engine; simulated aggregates for trying the UI

Rolling aggregate builds (rolling.enabled in the config): trigger_gated starts an incremental batch with isDataReady=true,
which waits for each readiness-gated dataset (is_readiness_gated in the model) to be signalled; readiness() reads the
batch's gate and signal() marks one dataset ready. Released aggregates build at once but go live only when the whole
batch ends. While a batch waits, the engine refuses any other batch on the model (409).

Guard (check_catalog): the tools work on one catalog only: catalog.name (and catalog.id if pinned; names starting
with catalog.name if allow_prefix). Catalogs in catalog.refuse are refused by name and id. Builds are incremental
only by default: trigger_incremental hard-codes isFullBuild=false. trigger_full sends isFullBuild=true only when the
config sets build.allow_full AND the caller passes allowed=True (the --allow-full flag).
"""
import json
import os
import random
import re
import ssl
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

try:
    import winreg
except ImportError:  # not on Windows: environment only
    winreg = None

ENDED = {"done", "failed", "cancelled", "canceled"}   # batchStatus of a finished batch (dataset readiness endpoint)
BUSY = {"inprogress", "in_progress", "new", "pending", "building", "running", "queued", "done"}  # "done" = built, not yet activated
FAILED = {"failed", "error", "cancelled", "canceled", "blocked"}


class Refused(Exception):
    """A safety rule stopped the call."""


class ApiError(Exception):
    def __init__(self, code, body):
        super().__init__("HTTP %s: %s" % (code, body[:300]))
        self.code = code


def uvar(name):
    v = None
    if winreg is not None:
        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as k:
                v = winreg.QueryValueEx(k, name)[0]
        except OSError:
            v = None
    return v or os.environ.get(name)


def parse_ts(s):
    if not s:
        return None
    try:
        d = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def iso(d):
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if d else None


def short_table(t):
    """as_agg_72a23dcb_agg_day_store -> agg_day_store (72a23dcb); keeps names readable in the UI."""
    m = re.match(r"as_agg_([0-9a-f]{8})_(.*)$", t or "")
    return ("%s (%s)" % (m.group(2), m.group(1))) if m else (t or "?")


def norm_instance(i, name=None):
    i = i or {}
    st = i.get("stats") or {}
    return {
        "instance": i.get("id"), "status": (i.get("status") or "").lower() or None, "batch": i.get("batchId"),
        "table": i.get("tableName"), "label": name or short_table(i.get("tableName")),
        "start": st.get("materializationStartTime"), "end": st.get("materializationEndTime"),
        "build_ms": st.get("buildDuration"), "rows": st.get("numberOfRows"), "message": (i.get("message") or "")[:160],
        "definition": i.get("definitionId"),
    }


def norm_readiness(r, bid=None):
    """The readiness endpoint's answer in the console's shape."""
    r = r if isinstance(r, dict) else {}
    return {"batch": r.get("batchId") or bid, "status": (r.get("batchStatus") or "").lower() or None,
            "waiting": r.get("aggregatesWaiting") or 0, "released": r.get("aggregatesReleased") or 0,
            "datasets": [{"id": d.get("datasetId"), "name": d.get("datasetName"), "status": d.get("status"), "source": d.get("source"),
                          "at": d.get("statusAt")} for d in r.get("datasets") or []]}


def check_catalog(cfg, cat, matches):
    """Raise Refused unless cat is the one catalog the config allows. matches = catalogs with that name."""
    name, cid, c = cat.get("name"), cat.get("id"), cfg.catalog
    for r in c["refuse"] or []:
        if (r.get("id") and cid == r["id"]) or (r.get("name") and (name or "").lower() == r["name"].lower()):
            raise Refused("refused catalog %s: listed in catalog.refuse" % name)
    if c["allow_prefix"]:
        if not (name or "").startswith(c["name"]):
            raise Refused("catalog not allowed: only %s or %s* (got %s)" % (c["name"], c["name"], name))
    elif name != c["name"]:
        raise Refused("catalog not allowed: only %s (got %s)" % (c["name"], name))
    if c["id"] and cid != c["id"]:
        raise Refused("catalog not allowed: %s must have id %s (got %s)" % (name, c["id"], cid))
    if len(matches) != 1:
        raise Refused("catalog %s found %d times; expected exactly once" % (name, len(matches)))


class Engine:
    """A real AtScale engine, as named in the config."""

    def __init__(self, cfg, catalog_name=None):
        self.cfg, self.target = cfg, "live"
        catalog_name = catalog_name or cfg.catalog["name"]
        base = cfg.catalog["name"]
        if catalog_name != base and not (cfg.catalog["allow_prefix"] and catalog_name.startswith(base)):
            raise Refused("catalog not allowed: %s (config allows %s)" % (catalog_name, base))
        self.catalog_name = catalog_name
        e = cfg.engine
        self._tokvar = e["token_env"]
        if not self._tokvar:
            raise SystemExit("engine.token_env is not set in the config")
        host = (e["url"] or (uvar(e["url_env"]) if e["url_env"] else None) or "").rstrip("/")
        if host.endswith("/api"):
            host = host[:-4]
        if not host:
            raise SystemExit("no engine URL: set engine.url or the variable named in engine.url_env")
        self._ctx = ssl.create_default_context() if e["verify_tls"] else ssl._create_unverified_context()
        self.host = host
        self.host_label = re.sub(r"^https?://", "", host)
        self._cat = None

    # -- transport -------------------------------------------------------------------------------------------
    def token(self):
        tok = uvar(self._tokvar)
        if not tok:
            raise SystemExit("%s is not set" % self._tokvar)
        return tok

    def call(self, method, path, body=None, timeout=60, bearer=None):
        req = urllib.request.Request(self.host + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Authorization": "Bearer " + (bearer or self.token()), "Content-Type": "application/json",
                                              "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, context=self._ctx, timeout=timeout) as r:
                t = r.read().decode()
        except urllib.error.HTTPError as e:
            raise ApiError(e.code, e.read().decode(errors="replace")) from None
        t = t.strip()
        return json.loads(t) if t[:1] in ("{", "[") else t

    def version(self):
        return "live"

    # -- catalog ---------------------------------------------------------------------------------------------
    def catalog(self, refresh=False):
        if self._cat and not refresh:
            return self._cat
        cats = self.call("GET", "/v1/catalogs")
        cats = cats.get("data", cats) if isinstance(cats, dict) else cats
        matches = [c for c in cats if c.get("name") == self.catalog_name]
        if not matches:
            raise Refused("catalog %s not found on %s" % (self.catalog_name, self.host_label))
        cat = matches[0]
        check_catalog(self.cfg, cat, matches)
        models = cat.get("models") or []
        want_id, want_name = self.cfg.catalog["model_id"], self.cfg.catalog["model"]
        if want_id:
            if want_id not in [m.get("id") for m in models]:
                raise Refused("model %s not in %s" % (want_id, self.catalog_name))
            mid = want_id
        else:
            named = [m for m in models if m.get("name") == want_name] if want_name else models
            if len(named) != 1:
                raise Refused("cannot pick one model in %s (set catalog.model): %s" % (self.catalog_name, [m.get("name") for m in models]))
            mid = named[0]["id"]
        self._cat = {"name": cat["name"], "id": cat["id"], "model_id": mid,
                     "model": next((m.get("name") for m in models if m.get("id") == mid), None),
                     "caption": cat.get("caption")}
        return self._cat

    # -- aggregates ------------------------------------------------------------------------------------------
    def aggregates(self):
        cid = self.catalog()["id"]
        rows = []
        for p in range(1, 51):   # pages start at 1 and hold at most 100 (page=0 or size=200 gives HTTP 400 on some engines)
            r = self.call("GET", "/v1/aggregates?catalogId=%s&page=%d&size=100" % (cid, p))
            d = r.get("data", r) if isinstance(r, dict) else r
            rows += d
            if len(d) < 100:
                break
        out = []
        for a in rows:
            if a.get("catalogId") not in (None, cid):
                continue
            nm = a.get("name") if a.get("name") != a.get("id") else None
            x = norm_instance(a.get("latestInstance") or {}, nm)
            x.update({"id": a.get("id"), "incremental": a.get("incremental"), "blocked": a.get("blocked"),
                      "avg_build_ms": (a.get("stats") or {}).get("averageBuildDuration")})
            if not x["status"]:
                x["status"] = (a.get("status") or "").lower() or None
            out.append(x)
        return sorted(out, key=lambda x: x["label"] or "")

    def instances(self, max_pages=20):
        cid = self.catalog()["id"]
        allr = []
        for p in range(1, max_pages + 1):
            r = self.call("GET", "/v1/aggregates/instances?catalogId=%s&size=100&page=%d" % (cid, p))
            d = r.get("data", []) if isinstance(r, dict) else r
            allr += d
            if len(d) < 100:
                break
        return [norm_instance(i) for i in allr]

    def query_mapping(self):
        """Which Snowflake warehouse serves each query type (Design Center 'Query Mapping'). Read only; keeps only the
        connection name, its warehouse and its query roles (no hosts, users or secrets)."""
        out = []
        for dw in self.call("GET", "/v1/data-warehouses") or []:
            try:
                d = self.call("GET", "/v1/data-warehouses/snowflake/%s" % dw["id"])
            except ApiError:
                continue
            for c in d.get("connections") or []:
                out.append({"data_warehouse": d.get("name"), "connection": c.get("name"),
                            "warehouse": (c.get("extraProperties") or {}).get("warehouse"), "roles": list(c.get("queryRoles") or [])})
        return out

    def batch_instances(self, bid):
        """All instances of one batch, failed ones included (GET /v1/aggregates show only each definition's current one)."""
        r = self.call("GET", "/v1/aggregates/instances?catalogId=%s&batchId=%s&size=100" % (self.catalog()["id"], bid))
        return [norm_instance(i) for i in (r.get("data", []) if isinstance(r, dict) else r)]

    # -- rolling aggregate builds: read the gate ---------------------------------------------------------------
    def gated_datasets(self):
        """Datasets flagged is-readiness-gated in the deployed model (the catalog export), by name. Empty means a gated
        batch builds at once: the flag is missing (an sml-cli older than 2026.12 drops it without an error)."""
        exp = self.call("GET", "/v1/catalogs/%s/export" % self.catalog()["id"], timeout=120)
        ds = exp.get("data-sets") or []
        ds = ds.get("data-set", ds) if isinstance(ds, dict) else ds
        return sorted(d.get("name") for d in ds if (d.get("physical") or {}).get("is-readiness-gated"))

    def readiness(self, bid):
        """The gate of one batch: {batch, status, waiting, released, datasets: [{id, name, status, source, at}]}.
        A batch that never gated has no datasets and zero counts."""
        return norm_readiness(self.call("GET", "/v1/dataset-readiness/batches/%s" % bid), bid)

    # -- calls that change state ------------------------------------------------------------------------------
    def signal(self, dataset_id):
        """Mark one dataset Ready in every gated batch waiting on it. Returns the batch ids it reached. An empty list means
        no batch was waiting: the engine keeps nothing for later batches."""
        r = self.call("POST", "/v1/dataset-readiness/datasets/%s/ready" % dataset_id)
        return [b.get("batchId") for b in ((r or {}).get("affectedBatches") or [])] if isinstance(r, dict) else []

    def trigger_gated(self, wait_minutes):
        """Start a gated incremental batch (isDataReady=true, waitReadyTime=wait_minutes). Same guard as trigger_incremental."""
        cat = self.catalog(refresh=True)
        busy = [a["label"] for a in self.aggregates() if a["status"] in BUSY]
        if busy:
            raise Refused("aggregates already in progress: %s" % ", ".join(busy))
        w = int(wait_minutes)
        if w < 1:
            raise Refused("rolling.wait_minutes must be at least 1")
        path = "/v1/aggregates-batch/catalogs/%s/models/%s?isFullBuild=false&isDataReady=true&waitReadyTime=%d" % (cat["id"], cat["model_id"], w)
        assert "isFullBuild=false" in path and "isFullBuild=true" not in path
        resp = self.call("POST", path, {"gracePeriodOverrides": dict(self.cfg.build["grace_overrides"] or {})})
        bid = ((resp or {}).get("batch") or {}).get("id") if isinstance(resp, dict) else None
        return {"batch": bid, "gated": True, "wait_minutes": w}

    def trigger_incremental(self):
        cat = self.catalog(refresh=True)  # re-check the guard right before the call
        busy = [a["label"] for a in self.aggregates() if a["status"] in BUSY]
        if busy:
            raise Refused("aggregates already in progress: %s" % ", ".join(busy))
        path = "/v1/aggregates-batch/catalogs/%s/models/%s?isFullBuild=false" % (cat["id"], cat["model_id"])
        assert "isFullBuild=false" in path and "isFullBuild=true" not in path
        resp = self.call("POST", path, {"gracePeriodOverrides": dict(self.cfg.build["grace_overrides"] or {})})
        bid = ((resp or {}).get("batch") or {}).get("id") if isinstance(resp, dict) else None
        return {"batch": bid, "response_keys": sorted(resp.keys()) if isinstance(resp, dict) else str(resp)[:200]}


    def trigger_full(self, allowed=False):
        """Full build of the model (every aggregate rebuilt from the fact). Needs build.allow_full and allowed=True."""
        if not (allowed and self.cfg.build["allow_full"]):
            raise Refused("full builds need build.allow_full: true in the config and --allow-full")
        cat = self.catalog(refresh=True)
        busy = [a["label"] for a in self.aggregates() if a["status"] in BUSY]
        if busy:
            raise Refused("aggregates already in progress: %s" % ", ".join(busy))
        path = "/v1/aggregates-batch/catalogs/%s/models/%s?isFullBuild=true" % (cat["id"], cat["model_id"])
        resp = self.call("POST", path, {})
        bid = ((resp or {}).get("batch") or {}).get("id") if isinstance(resp, dict) else None
        return {"batch": bid, "full": True, "response_keys": sorted(resp.keys()) if isinstance(resp, dict) else str(resp)[:200]}


class MockEngine:
    """Simulated engine: 6 aggregates that build over about a minute after a trigger. No network."""

    NAMES = ["agg_day_region", "agg_day_store", "agg_day_product", "agg_month_region", "agg_day_product_store", "d_product_group"]
    DATASETS = {"agg_day_region": "fact_sales", "agg_day_store": "fact_sales", "agg_day_product": "fact_sales",
                "agg_month_region": "fact_sales", "agg_day_product_store": "fact_returns", "d_product_group": "fact_returns"}
    DS_IDS = {"fact_sales": "mockds00-0000-5000-8000-000000000001", "fact_returns": "mockds00-0000-5000-8000-000000000002",
              "dim_product": "mockds00-0000-5000-8000-000000000003"}

    def __init__(self, cfg, catalog_name=None):
        self.cfg = cfg
        self.target, self.catalog_name, self.host_label = "mock", catalog_name or cfg.catalog["name"], "mock engine (no network)"
        self._lock = threading.Lock()
        self._batches = []  # (batch id, start, [(name, start offset s, duration s, rows, fail)])
        self._gates = {}    # gated batch id -> {"deadline": datetime, "ready": {dataset: signal time or None}}
        self.speed = 1.0    # selftest: aggregate durations are multiplied by this
        now = datetime.now(timezone.utc) - timedelta(hours=2)
        self._batches.append(self._plan(now, done=True))

    def version(self):
        return "mock"

    def catalog(self, refresh=False):
        return {"name": self.catalog_name, "id": "mock-0000-5000-8000-000000000001", "model_id": "mock-model",
                "model": self.cfg.catalog["model"] or "model", "caption": "simulated %s" % self.catalog_name}

    def _plan(self, start, done=False):
        bid = "mock%04x-%s" % (random.randint(0, 65535), "0000-4000-8000-%012x" % random.randint(0, 2 ** 48))
        plan, off = [], 2.0
        fail = getattr(self, "fail_next", None)
        self.fail_next = None
        for i, n in enumerate(self.NAMES):
            dur = random.uniform(6, 25) * (3 if "product_store" in n else 1) * self.speed
            plan.append((n, off * self.speed, dur, random.randint(10, 500000), n == fail))
            off += random.uniform(1, 6)
        return (bid, start, plan)

    def _release_times(self, bid, now):
        """Gated batch: when each aggregate may start (its dataset's signal, or the deadline), None while it waits."""
        g = self._gates[bid]
        out = {}
        for n, ds in self.DATASETS.items():
            t = g["ready"].get(ds)
            out[n] = t if t is not None else (g["deadline"] if now >= g["deadline"] else None)
        return out

    def _state(self, entry, now):
        bid, start, plan = entry
        rel = self._release_times(bid, now) if bid in self._gates else None
        rows_out = []
        for i, (n, off, dur, rows, fail) in enumerate(plan):
            base = start if rel is None else rel.get(n)
            if base is None:
                rows_out.append((i, n, rows, "new", None, None, dur))
                continue
            s, e = base + timedelta(seconds=off), base + timedelta(seconds=off + dur)
            if now < s:
                rows_out.append((i, n, rows, "new", None, None, dur))
            elif now < e:
                rows_out.append((i, n, rows, "inprogress", s, None, dur))
            else:
                rows_out.append((i, n, rows, "failed" if fail else "active", s, e, dur))
        if rel is not None and any(r[3] in ("new", "inprogress") for r in rows_out):
            # a gated batch activates as a whole: built aggregates wait as "done" until every one has built
            rows_out = [r if r[3] != "active" else r[:3] + ("done",) + r[4:] for r in rows_out]
        elif rel is not None and any(r[3] == "failed" for r in rows_out):
            # one failure fails the whole gated batch: nothing goes live
            rows_out = [r[:3] + ("failed",) + r[4:] for r in rows_out]
        out = []
        for i, n, rows, st, s2, e2, dur in rows_out:
            out.append({"instance": "%s-%d" % (bid[:8], i), "status": st, "batch": bid, "table": "as_agg_%08x_%s" % (i, n),
                        "label": n, "start": iso(s2), "end": iso(e2), "build_ms": int(dur * 1000) if e2 else None,
                        "rows": rows if e2 else None, "message": "Activated by batch [%s]" % bid if e2 else "", "definition": "def-%d" % i,
                        "id": "def-%d" % i, "incremental": True, "blocked": False, "avg_build_ms": None})
        return out

    def aggregates(self):
        with self._lock:
            return self._state(self._batches[-1], datetime.now(timezone.utc))

    def instances(self, max_pages=20):
        now = datetime.now(timezone.utc)
        with self._lock:
            return [x for b in self._batches for x in self._state(b, now)]

    def batch_instances(self, bid):
        return [x for x in self.instances() if x["batch"] == bid]

    def gated_datasets(self):
        return sorted(set(self.DATASETS.values()))

    def readiness(self, bid):
        now = datetime.now(timezone.utc)
        with self._lock:
            entry = next((b for b in self._batches if b[0] == bid), None)
            if entry is None:
                raise ApiError(404, "No batch has this ID")
            st = self._state(entry, now)
            if bid not in self._gates:
                return norm_readiness({"batchId": bid, "batchStatus": "inprogress" if any(x["status"] in BUSY for x in st) else "done"})
            g = self._gates[bid]
            timed_out = now >= g["deadline"]
            ds = []
            for name in sorted(set(self.DATASETS.values())):
                at = g["ready"].get(name)
                ready = at is not None or timed_out   # like the engine: after the timeout every dataset reads Ready from ApiCall
                ds.append({"datasetId": self.DS_IDS[name], "datasetName": name, "status": "Ready" if ready else "NotReady",
                           "source": "ApiCall", "statusAt": iso(at or (g["deadline"] if timed_out else None))})
            ds.append({"datasetId": self.DS_IDS["dim_product"], "datasetName": "dim_product", "status": "AlwaysReady", "source": "Immutable"})
            waiting = sum(1 for x in st if x["status"] == "new" and not x["start"] and not timed_out
                          and g["ready"].get(self.DATASETS[x["label"]]) is None)
            status = "waitingforreadiness" if waiting else ("inprogress" if any(x["status"] in BUSY for x in st) else
                                                            "failed" if any(x["status"] in FAILED for x in st) else "done")
            return norm_readiness({"batchId": bid, "batchStatus": status, "aggregatesWaiting": waiting,
                                   "aggregatesReleased": len(st) - waiting, "datasets": ds})

    def signal(self, dataset_id):
        name = next((k for k, v in self.DS_IDS.items() if v == dataset_id), None)
        now = datetime.now(timezone.utc)
        hit = []
        with self._lock:
            for bid, g in self._gates.items():
                if g["ready"].get(name, 1) is None and now < g["deadline"]:
                    g["ready"][name] = now
                    hit.append(bid)
        return hit

    def trigger_gated(self, wait_minutes):
        if any(a["status"] in BUSY for a in self.aggregates()):
            raise Refused("aggregates already in progress")
        with self._lock:
            b = self._plan(datetime.now(timezone.utc))
            self._batches.append(b)
            self._gates[b[0]] = {"deadline": b[1] + timedelta(minutes=float(wait_minutes)),
                                 "ready": {d: None for d in set(self.DATASETS.values())}}
        return {"batch": b[0], "gated": True, "wait_minutes": wait_minutes}

    def query_mapping(self):
        return [{"data_warehouse": "mock", "connection": "build_xs", "warehouse": "MOCK_WH_XS", "roles": ["agg_creation_role"]},
                {"data_warehouse": "mock", "connection": "system_s", "warehouse": "MOCK_WH_S", "roles": ["system_query_role"]}]

    def trigger_incremental(self):
        if any(a["status"] in BUSY for a in self.aggregates()):
            raise Refused("aggregates already in progress")
        with self._lock:
            b = self._plan(datetime.now(timezone.utc))
            self._batches.append(b)
        return {"batch": b[0], "response_keys": ["batch"]}


    def trigger_full(self, allowed=False):
        if not (allowed and self.cfg.build["allow_full"]):
            raise Refused("full builds need build.allow_full: true in the config and --allow-full")
        r = self.trigger_incremental()
        return dict(r, full=True)


def make_engine(target, cfg, catalog_name=None):
    return MockEngine(cfg, catalog_name) if target == "mock" else Engine(cfg, catalog_name)

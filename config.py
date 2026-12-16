"""Load one environment's settings for the console and the scheduler.

A config file (YAML, or JSON if PyYAML is missing) names everything that is specific to one AtScale environment:
the engine URL and token variable names, the one catalog the tools may touch, the fact table and its load stamp,
how to read the warehouse, the schedule rules and the optional sums check. See config.example.yml.

Nothing secret goes in the file: it holds the NAMES of the environment variables that hold the URL and token.
"""
import copy
import json
import os
import re

DEFAULTS = {
    "name": None,                     # label for the UI and the runs folder: runs/<name>/
    "engine": {
        "url_env": None,              # env var holding the AtScale host (bare host or .../api)
        "url": None,                  # or the host itself (not secret)
        "token_env": None,            # env var holding the AtScale API token (never the token itself)
        "verify_tls": True,           # false only for a local self-signed engine
    },
    "catalog": {
        "name": None,                 # the one catalog the tools may touch
        "id": None,                   # optional pin: the catalog id must also match
        "allow_prefix": False,        # also allow catalogs whose name starts with 'name' (test copies)
        "model": None,                # model name; or
        "model_id": None,             # model id pin; with neither, the catalog must have exactly one model
        "refuse": [],                 # [{name:, id:}] catalogs refused by name or id, whatever else is set
    },
    "build": {
        "mode": "partition",          # partition | append | full: how the model's aggregates are refreshed after a load
        "allow_full": False,          # full builds (isFullBuild=true) are possible only with this AND --allow-full
        "grace_overrides": {},        # dataset name -> seconds, sent as gracePeriodOverrides on an incremental trigger
    },
    "rolling": {                      # rolling aggregate builds: the batch waits until each gated dataset is signalled ready
        "enabled": False,             # true: builds start as gated batches (isDataReady=true); needs is_readiness_gated datasets
        "wait_minutes": 60,           # waitReadyTime: after this the engine builds everything anyway (whole minutes, at least 1)
        "late_after_minutes": None,   # a gated dataset not ready this long after the batch parks is late; null = 3/4 of wait_minutes
        "on_late": "prompt",          # prompt | wait | build: ask the operator, keep waiting, or signal the late datasets now
        "datasets": {},               # gated dataset name -> {table: DB.SCHEMA.TABLE} the scheduler watches (metadata only) to
                                      # signal it; the main fact (fact.table) needs no entry; a dataset with no table is
                                      # signalled from the console (Mark ready) or by the timeout
        "main_dataset": None,         # the gated dataset name of fact.table (signalled when the scheduler sees its load)
        "ready_max_age_minutes": None,  # a ready call older than this when a batch could use it is ignored; null = wait_minutes
    },
    "dimensions": {
        "watch": [],                  # DB.SCHEMA.TABLE of the dimension tables to watch (metadata only)
        "on_change": "alert",         # alert | full: what to do when a watched dimension table changes
    },
    "fact": {
        "table": None,                # DB.SCHEMA.TABLE of the incrementally loaded fact table
        "load_ts": None,              # column: when the row was loaded (the incremental indicator)
        "business_date": None,        # column: the business date the row belongs to (the day an aggregate rewrites)
        "grace_s": 3600,              # the model's grace period on the fact dataset
    },
    "warehouse": {
        "reader": "none",             # none | snowflake | atscale_sample | plugin:<module>:<Class>
        "query_history_db": None,     # database whose INFORMATION_SCHEMA.QUERY_HISTORY is read; default: the fact's
        "aggregate_schema": None,     # DB.SCHEMA where AtScale writes aggregate tables
        "max_rows": None,             # rows one reader call can return (for plugins that cap results); null = no cap
        "snowflake": {                # for reader: snowflake (key-pair auth; nothing secret here)
            "account": None, "user": None, "role": None, "warehouse": None,
            "private_key_env": None,  # NAME of the env var holding the path to the private key file
            "private_key_passphrase_env": None,
        },
        "atscale_sample": {           # for reader: atscale_sample (an undocumented AtScale route)
            "connection": None,       # the AtScale warehouse connection name
            "bearer_env": None,       # NAME of the env var holding a session bearer token (not the API token)
        },
        "options": {},                # free-form settings for a plugin reader
    },
    "schedule": {
        "timezone": "UTC",            # the business's time zone: night window and blackout are in it
        "night": [1, 4],              # hours [start, end) when held builds run without approval
        "blackout": None,             # [[h, m], [h, m]]: never trigger in this window (e.g. a maintenance job)
        "main_load_minutes": None,    # [first, last] minute of the load stamp for the main hourly load; null = any load
        "default_commit_s": 2700,     # seconds past the hour (UTC) the load usually commits, before any are learned
        "warn_days": 3,               # rewrite window wider than this: build with a warning
        "hold_days": 14,              # wider than this: hold for the night window or approval
        "hold_lines": 50_000_000,     # more lines than this in the window: hold too
        "sums_lookback_days": 3,      # sums check starts at most this many days back
    },
    "sums_check": {
        "command": None,              # list; placeholders {python} {catalog} {since_day} {config}. Lines "<check> PASS|FAIL"
        "cwd": None,
        "timeout_s": 3600,
    },
}

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


class ConfigError(Exception):
    pass


def _merge(base, over):
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if k not in out:
            raise ConfigError("unknown setting: %s" % k)
        if isinstance(out[k], dict) and out[k] and isinstance(v, dict):
            for kk in v:
                if kk not in out[k]:
                    raise ConfigError("unknown setting: %s.%s" % (k, kk))
            out[k] = dict(out[k], **v)
        else:
            out[k] = v
    return out


def _read(path):
    with open(path, encoding="utf-8") as f:
        txt = f.read()
    if path.lower().endswith((".yml", ".yaml")):
        try:
            import yaml
        except ImportError:
            raise ConfigError("PyYAML is not installed: pip install pyyaml, or use a .json config") from None
        return yaml.safe_load(txt) or {}
    return json.loads(txt)


class Config(dict):
    """The merged settings, with attribute access to the sections (cfg.engine['token_env'])."""

    def __getattr__(self, k):
        try:
            return self[k]
        except KeyError:
            raise AttributeError(k) from None

    @property
    def has_reader(self):
        return self.warehouse["reader"] not in (None, "none")

    def table_parts(self, dotted):
        parts = (dotted or "").split(".")
        if len(parts) != 3 or not all(IDENT.match(p) for p in parts):
            raise ConfigError("expected DB.SCHEMA.TABLE with plain identifiers, got %r" % dotted)
        return parts


def validate(c):
    if not c.name or not re.match(r"^[A-Za-z0-9_-]+$", c.name):
        raise ConfigError("name is required: letters, digits, _ or -")
    if not c.catalog["name"]:
        raise ConfigError("catalog.name is required")
    if c.engine["token_env"] and not re.match(r"^[A-Z][A-Z0-9_]*$", c.engine["token_env"]):
        raise ConfigError("engine.token_env must be an environment variable NAME, not a token")
    if c.build["mode"] not in ("partition", "append", "full"):
        raise ConfigError("build.mode must be partition, append or full")
    if c.build["mode"] == "full" and not c.build["allow_full"]:
        raise ConfigError("build.mode full needs build.allow_full: true")
    if c.dimensions["on_change"] not in ("alert", "full"):
        raise ConfigError("dimensions.on_change must be alert or full")
    if c.dimensions["on_change"] == "full" and c.dimensions["watch"] and not c.build["allow_full"]:
        raise ConfigError("dimensions.on_change full needs build.allow_full: true")
    for t in c.dimensions["watch"] or []:
        c.table_parts(t)
    r = c.warehouse["reader"]
    if not (r in ("none", None, "snowflake", "atscale_sample") or (isinstance(r, str) and re.match(r"^plugin:[A-Za-z_][\w.]*:[A-Za-z_]\w*$", r))):
        raise ConfigError("warehouse.reader must be none, snowflake, atscale_sample or plugin:<module>:<Class>")
    if c.has_reader:
        if r == "atscale_sample":
            s = c.warehouse["atscale_sample"] or {}
            if not s.get("connection"):
                raise ConfigError("warehouse.atscale_sample.connection is required for reader: atscale_sample")
            if not (s.get("bearer_env") and re.match(r"^[A-Z][A-Z0-9_]*$", s["bearer_env"])):
                raise ConfigError("warehouse.atscale_sample.bearer_env must be an environment variable NAME")
        if r == "snowflake":
            sf = c.warehouse["snowflake"] or {}
            for k in ("account", "user", "role", "warehouse", "private_key_env"):
                if not sf.get(k):
                    raise ConfigError("warehouse.snowflake.%s is required for reader: snowflake" % k)
            for k in ("private_key_env", "private_key_passphrase_env"):
                if sf.get(k) and not re.match(r"^[A-Z][A-Z0-9_]*$", sf[k]):
                    raise ConfigError("warehouse.snowflake.%s must be an environment variable NAME" % k)
        for k in ("table", "load_ts", "business_date"):
            if not c.fact[k]:
                raise ConfigError("fact.%s is required when a warehouse reader is set" % k)
        c.table_parts(c.fact["table"])
        for k in ("load_ts", "business_date"):
            if not IDENT.match(c.fact[k]):
                raise ConfigError("fact.%s must be a plain column name" % k)
        if c.warehouse["aggregate_schema"] and len(c.warehouse["aggregate_schema"].split(".")) != 2:
            raise ConfigError("warehouse.aggregate_schema must be DB.SCHEMA")
    ro = c.rolling
    if ro["enabled"]:
        if c.build["mode"] == "full":
            raise ConfigError("rolling.enabled needs build.mode partition or append (gated batches are incremental)")
        w = ro["wait_minutes"]
        if not (isinstance(w, int) and not isinstance(w, bool) and w >= 1):
            raise ConfigError("rolling.wait_minutes must be a whole number of minutes, at least 1")
        la = ro["late_after_minutes"]
        if la is not None and not (isinstance(la, (int, float)) and 0 < la < w):
            raise ConfigError("rolling.late_after_minutes must be above 0 and below rolling.wait_minutes")
        if ro["on_late"] not in ("prompt", "wait", "build"):
            raise ConfigError("rolling.on_late must be prompt, wait or build")
        if not isinstance(ro["datasets"], dict):
            raise ConfigError("rolling.datasets must map dataset names to {table: DB.SCHEMA.TABLE}")
        for name, d in ro["datasets"].items():
            if not isinstance(d, dict) or set(d) - {"table"}:
                raise ConfigError("rolling.datasets.%s takes only table" % name)
            if d.get("table"):
                c.table_parts(d["table"])
        ma = ro["ready_max_age_minutes"]
        if ma is not None and not (isinstance(ma, (int, float)) and not isinstance(ma, bool) and ma > 0):
            raise ConfigError("rolling.ready_max_age_minutes must be a number of minutes above 0")
        if ro["main_dataset"] is not None and not isinstance(ro["main_dataset"], str):
            raise ConfigError("rolling.main_dataset must be the gated dataset name of fact.table")
    n = c.schedule["night"]
    if not (isinstance(n, (list, tuple)) and len(n) == 2 and 0 <= n[0] < n[1] <= 24):
        raise ConfigError("schedule.night must be [start_hour, end_hour)")
    from zoneinfo import ZoneInfo
    try:
        ZoneInfo(c.schedule["timezone"])
    except Exception:  # noqa: BLE001
        raise ConfigError("unknown time zone %r" % c.schedule["timezone"]) from None
    cmd = c.sums_check["command"]
    if cmd is not None and not (isinstance(cmd, list) and all(isinstance(x, str) for x in cmd)):
        raise ConfigError("sums_check.command must be a list of strings")
    return c


def load(path):
    c = Config(_merge(DEFAULTS, _read(path)))
    c["_path"] = os.path.abspath(path)
    return validate(c)


def mock(rolling=False):
    """Built-in settings for --target mock: no engine, no warehouse, no customer data. rolling=True: two gated facts
    (fact_sales, the main fact, and fact_returns, signalled from the console or by the timeout)."""
    over = {
        "name": "mock",
        "catalog": {"name": "sales_incr", "model": "sales"},
        "build": {"grace_overrides": {"fact_sales": 3600}},
        "fact": {"table": "DEMO_DB.SALES.FACT_SALES", "load_ts": "LOADED_AT", "business_date": "SALE_DATE"},
        "schedule": {"timezone": "Europe/London"},
    }
    if rolling:
        over["name"] = "mock-rolling"
        over["rolling"] = {"enabled": True, "wait_minutes": 10, "main_dataset": "fact_sales", "datasets": {"fact_returns": {}}}
    c = Config(_merge(DEFAULTS, over))
    c["_path"] = None
    return validate(c)

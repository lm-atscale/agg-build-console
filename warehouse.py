"""Read-only warehouse checks on the fact table and the build's statements (Snowflake SQL).

SnowflakeSQL holds every query; a reader only supplies run(sql) -> (columns, rows). Readers:
  none                      no warehouse reads (loads are simulated; the console shows what the scheduler logged)
  snowflake                 snowflake-connector-python with key-pair auth and a read-only role (warehouse.snowflake)
  atscale_sample            AtScale's own warehouse connection, through its data-preview route (warehouse.atscale_sample)
  plugin:<module>:<Class>   your own subclass of SnowflakeSQL, e.g. one that runs SQL through another service
Every query packs its result into one JSON row, so a reader that returns few rows per call still works.
Every fact-table query here is bounded by the load-stamp column; no unbounded scans.

  latest_load()            newest load stamp in the last 3 days of loads
  table_meta()             last-altered time and row count of the fact table (metadata only)
  tables_present(names)    which aggregate tables exist (metadata only)
  loads_after(ts)          each load stamp after ts: lines, business-day range, late lines
  load_before(utc)         newest load stamp at or before a UTC time: the watermark a build started then would see
  window(wm)               business days of every line loaded after wm minus grace: the days the next build rewrites
  statements(f, t, pfx)    write statements on the batch's aggregate tables, from INFORMATION_SCHEMA.QUERY_HISTORY
"""
import importlib
import json
import os
import re

TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?( [+-]\d{2}:?\d{2})?$")


def _ts(s):
    s = str(s).strip()
    if not TS_RE.match(s):
        raise ValueError("unexpected timestamp format: %r" % s)
    return s


class SnowflakeSQL:
    """The checks, as Snowflake SQL. Subclasses implement run(sql) and may set max_rows (rows a call can return)."""
    max_rows = None

    def __init__(self, cfg, engine=None):
        self.cfg, self.eng = cfg, engine
        f, w = cfg.fact, cfg.warehouse
        self.fact = f["table"]
        self.db, self.schema, self.table = cfg.table_parts(f["table"])
        self.load_ts, self.bdate, self.grace_s = f["load_ts"], f["business_date"], int(f["grace_s"])
        self.qh_db = w["query_history_db"] or self.db
        self.agg_schema = w["aggregate_schema"]
        if w.get("max_rows"):
            self.max_rows = int(w["max_rows"])

    def run(self, sql):
        raise NotImplementedError

    def _step(self):
        return max(1, self.max_rows - 2) if self.max_rows else 500

    # -- fact table --------------------------------------------------------------------------------------------
    def latest_load(self):
        c, r = self.run("select max(%s)::varchar from %s where %s >= dateadd(day, -3, current_timestamp())"
                        % (self.load_ts, self.fact, self.load_ts))
        return r[0][0]

    def table_meta(self):
        """Metadata only: when the fact table last changed and its row count. A load shows as a new LAST_ALTERED."""
        c, r = self.run("select last_altered::varchar, row_count from %s.information_schema.tables "
                        "where table_schema = '%s' and table_name = '%s'" % (self.db, self.schema, self.table))
        return {"last_altered": r[0][0], "row_count": int(r[0][1])} if r else None

    def tables_present(self, names):
        """Which of these aggregate tables exist in the aggregate schema (metadata only). Empty set if no schema is set."""
        if not self.agg_schema:
            return None
        db, sch = self.agg_schema.split(".")
        names = sorted({n for n in names if n and all(ch.isalnum() or ch == "_" for ch in n)})
        found, step = set(), self._step()
        for i in range(0, len(names), step):   # stay under the reader's row cap
            part = names[i:i + step]
            c, r = self.run("select table_name from %s.information_schema.tables where table_schema = '%s' "
                            "and table_name in (%s)" % (db, sch, ",".join("'%s'" % n for n in part)))
            found |= {x[0] for x in r}
        return found

    def loads_after(self, ts, limit_days=14):
        """Each load stamp after ts: lines, business-day range, late lines (business day before the stamp's day minus 1)."""
        L, D = self.load_ts, self.bdate
        sql = ("select array_agg(object_construct('ts', ts, 'n', n, 'dmin', dmin, 'dmax', dmax, 'late', late)) within group (order by ts)::string "
               "from (select %s::varchar ts, count(*) n, min(%s::date)::varchar dmin, max(%s::date)::varchar dmax, "
               "count_if(%s::date < %s::date - 1) late from %s "
               "where %s > '%s'::timestamp_tz and %s > dateadd(day, -%d, current_timestamp()) group by 1)"
               % (L, D, D, D, L, self.fact, L, _ts(ts), L, int(limit_days)))
        c, r = self.run(sql)
        return json.loads(r[0][0] or "[]")

    def load_before(self, utc):
        """utc: 'YYYY-MM-DD HH:MM:SS' UTC. Newest load stamp at or before that time (looks back 14 days of loads)."""
        t = _ts(utc) + " +00:00"
        L = self.load_ts
        c, r = self.run("select max(%s)::varchar from %s where %s > dateadd(day, -14, '%s'::timestamp_tz) "
                        "and %s <= '%s'::timestamp_tz" % (L, self.fact, L, t, L, t))
        return r[0][0]

    def window(self, wm, grace_s=None):
        """Lines loaded after wm minus grace, by business day. The oldest day is where the next build starts rewriting."""
        g = self.grace_s if grace_s is None else int(grace_s)
        L, D = self.load_ts, self.bdate
        sql = ("select array_agg(object_construct('d', d, 'n', n, 'maxload', m)) within group (order by d)::string from ("
               "select %s::date::varchar d, count(*) n, max(%s)::varchar m from %s "
               "where %s > dateadd(second, -%d, '%s'::timestamp_tz) group by 1)" % (D, L, self.fact, L, g, _ts(wm)))
        c, r = self.run(sql)
        return json.loads(r[0][0] or "[]")

    def dims_meta(self, tables):
        """Last-altered time of each watched dimension table (metadata only): {DB.SCHEMA.TABLE: last_altered}."""
        out, by_db = {}, {}
        for t in tables or []:
            db, sch, tb = self.cfg.table_parts(t)
            by_db.setdefault(db, []).append((sch, tb, t))
        step = self._step()
        for db, items in by_db.items():
            for i in range(0, len(items), step):
                part = items[i:i + step]
                cond = " or ".join("(table_schema = '%s' and table_name = '%s')" % (sch, tb) for sch, tb, _ in part)
                c, r = self.run("select table_schema, table_name, last_altered::varchar from %s.information_schema.tables where %s"
                                % (db, cond))
                for sch, tb, alt in r:
                    out["%s.%s.%s" % (db, sch, tb)] = alt
        return out

    # -- build statements --------------------------------------------------------------------------------------
    def statements(self, f, t, prefixes):
        """Write statements on the batch's aggregate tables ending between f and t (UTC), from INFORMATION_SCHEMA.QUERY_HISTORY,
        with execution, queue, compile, lock-wait and retry seconds, rows, cloud-services credits and warehouse size.
        INFORMATION_SCHEMA has no billed warehouse credits; those need ACCOUNT_USAGE."""
        pfx = [p for p in (prefixes or [""]) if re.match(r"^[0-9a-f]{0,8}$", p)]
        if not pfx:
            raise ValueError("no valid aggregate prefixes")
        like = " or ".join("query_text ilike '%%as_agg_%s%%'" % p for p in pfx)
        sql = """select array_agg(object_construct(
 'st', to_char(convert_timezone('UTC', start_time), 'HH24:MI:SS'),
 'start_utc', to_char(convert_timezone('UTC', start_time), 'YYYY-MM-DD HH24:MI:SS.FF3'),
 'end_utc', to_char(convert_timezone('UTC', end_time), 'YYYY-MM-DD HH24:MI:SS.FF3'),
 'type', query_type, 'status', execution_status, 'secs', round(total_elapsed_time/1000),
 'exec_s', round(execution_time/1000, 1), 'compile_s', round(compilation_time/1000, 1),
 'queued_s', round((coalesce(queued_provisioning_time,0) + coalesce(queued_repair_time,0) + coalesce(queued_overload_time,0))/1000, 1),
 'blocked_s', round(coalesce(transaction_blocked_time,0)/1000, 1), 'retry_s', round(coalesce(query_retry_time,0)/1000, 1),
 'gb', round(bytes_scanned/1e9, 2), 'rows', rows_produced, 'rows_ins', rows_inserted,
 'cs_credits', credits_used_cloud_services, 'error', left(error_message, 200),
 'agg', regexp_substr(query_text, 'as_agg_[A-Za-z0-9]+_[A-Za-z0-9_]{0,14}'),
 'days', array_to_string(array_distinct(regexp_substr_all(query_text, '20[0-9]{2}-[01][0-9]-[0-3][0-9]')), ','),
 'wh', warehouse_name, 'wh_size', warehouse_size, 'wh_type', warehouse_type, 'cluster', cluster_number, 'qid', query_id)) within group (order by start_time)::string
from table(%s.information_schema.query_history(
  end_time_range_start => to_timestamp_ltz('%s +00:00', 'YYYY-MM-DD HH24:MI:SS TZH:TZM'),
  end_time_range_end => to_timestamp_ltz('%s +00:00', 'YYYY-MM-DD HH24:MI:SS TZH:TZM'), result_limit => 5000))
where (%s) and query_type not in ('SELECT', 'DESCRIBE', 'SHOW')""" % (self.qh_db, _ts(f), _ts(t), like)
        c, r = self.run(sql)
        return json.loads(r[0][0] or "[]")


class ConnectorReader(SnowflakeSQL):
    """snowflake-connector-python, key-pair auth. Use a role that can read the fact table, INFORMATION_SCHEMA and
    the query history of the AtScale service user, and nothing else. The key file path comes from an environment
    variable; the key and its passphrase never go into the config."""

    def __init__(self, cfg, engine=None):
        super().__init__(cfg, engine)
        self.sf = cfg.warehouse["snowflake"]
        self._con = None

    def _connect(self):
        import snowflake.connector   # optional dependency: pip install snowflake-connector-python
        from cryptography.hazmat.primitives import serialization
        key_path = os.environ[self.sf["private_key_env"]]
        pw_env = self.sf.get("private_key_passphrase_env")
        pw = os.environ[pw_env].encode() if pw_env else None
        with open(key_path, "rb") as fh:
            key = serialization.load_pem_private_key(fh.read(), password=pw)
        der = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        return snowflake.connector.connect(account=self.sf["account"], user=self.sf["user"], private_key=der,
                                           role=self.sf["role"], warehouse=self.sf["warehouse"],
                                           session_parameters={"QUERY_TAG": "incr-build-console"})

    def run(self, sql):
        if self._con is None:
            self._con = self._connect()
        cur = self._con.cursor()
        try:
            cur.execute(sql)
            return [d[0] for d in cur.description], [list(r) for r in cur.fetchall()]
        finally:
            cur.close()


class AtScaleSampleReader(SnowflakeSQL):
    """SQL through AtScale's own warehouse connection, using the data-preview route that Design Center calls
    (POST /api/data-sources/conn/<connection>/query/sample). This route is not part of AtScale's documented public API:
    it can change without notice, and it needs a session bearer token, not the API token. The token is read in-process
    from the environment variable warehouse.atscale_sample.bearer_env names; getting one is up to you. The route returns
    at most 10 rows a call, which is enough: every query here packs its result into one row."""
    max_rows = 10

    def __init__(self, cfg, engine):
        super().__init__(cfg, engine)
        s = cfg.warehouse["atscale_sample"]
        self.path = "/api/data-sources/conn/%s/query/sample" % s["connection"]
        self.bearer_env = s["bearer_env"]

    def run(self, sql):
        tok = os.environ.get(self.bearer_env)
        if not tok:
            raise RuntimeError("%s is not set: the atscale_sample reader needs a session bearer token" % self.bearer_env)
        r = self.eng.call("POST", self.path, {"query": sql, "udf": None}, timeout=120, bearer=tok)["response"]
        return [c["name"] for c in r["columns"]], [x["values"] for x in r["rows"]]


def make_reader(cfg, engine, target):
    """The configured reader for a live target, else None (mock, or reader: none)."""
    if target != "live" or not cfg.has_reader:
        return None
    r = cfg.warehouse["reader"]
    if r == "snowflake":
        return ConnectorReader(cfg, engine)
    if r == "atscale_sample":
        return AtScaleSampleReader(cfg, engine)
    if r.startswith("plugin:"):
        _, mod, cls = r.split(":")
        return getattr(importlib.import_module(mod), cls)(cfg, engine)
    raise ValueError("unknown reader %s" % r)

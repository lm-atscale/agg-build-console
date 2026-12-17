# Aggregate build console

For: anyone who builds AtScale aggregates after each data load, full, incremental or rolling, and wants to see, and prove, that each build is on time, cheap and exact.

The console is a local web page plus a scheduler (`autorefresh.py`). Together they:

- watch the fact tables for each load to land
- read the model to learn how its aggregates are built (full, append incremental or partition incremental), and have you confirm that before anything can trigger
- before an incremental build, work out which business days it will rewrite, and hold an unusually large rewrite for approval
- for a model with several fact tables, run rolling builds: one batch per cycle that waits for every fact before anything goes live
- trigger the build through the public AtScale v1 API and follow every aggregate to the end
- check the refreshed aggregates against the raw table
- record each build's time, rows written, data read, warehouse and estimated credits

![Overview: hourly loads above the builds they triggered](docs/screenshots/1_overview_loads_and_builds.png)

*Overview, on the demo data in `demo/`. Yellow bars are loads (height = lines; pink = the load holds lines for earlier days). White bars below are AtScale builds (width = how long it ran). Two builds in a row rewrote 29 business days because one load carried four lines dated four weeks back.*

Tested on the built-in mock engine, read-only against AtScale on containers, and with live incremental and rolling builds on a local AtScale engine. The Snowflake reader (`reader: snowflake`) is new and not yet tested against a live account.

## Contents

- [How incremental aggregates work](#how-incremental-aggregates-work)
- [What the data and model must have](#what-the-data-and-model-must-have)
- [Confirm the build type before the first build](#confirm-the-build-type-before-the-first-build)
- [Settings to apply](#settings-to-apply)
- [What the console shows](#what-the-console-shows)
- [How it follows loads and builds](#how-it-follows-loads-and-builds)
- [Warehouse readers](#warehouse-readers)
- [Setup](#setup)
- [Running it](#running-it)
- [Safety rules](#safety-rules)
- [Build types and dimension changes](#build-types-and-dimension-changes)
- [Rolling builds (several facts, one batch)](#rolling-builds-several-facts-one-batch)
- [Files](#files)

## How incremental aggregates work

Read this first if you have not set up an incremental model before. Skip it if you run only full builds.

**The incremental indicator.** In the model, the fact dataset names an incremental indicator column and a grace period. Use the load timestamp, the time the row landed in the warehouse. An incremental build reads only rows whose indicator is newer than the newest value the previous build saw, minus the grace period. The grace covers loads that commit late. It also means each build re-reads the previous build's last load.

**Append mode adds rows.** Without partition mode, the build adds the new rows to the existing aggregate rows. This suits fact tables where rows are only ever inserted.

**Partition mode rewrites days.** With the model setting `aggregate.incrementalUpdate.partition.enabled: true`, the engine finds the oldest business day among the new rows. It replaces the aggregate rows from that day onward with fresh rows from the fact table. Late lines and updated lines are then counted exactly.

The cost of a partition build follows the oldest business day among the new rows, not the number of new rows:

| What arrived since the last build | Days rewritten |
|---|---|
| Today's lines only | 1 |
| Some lines for yesterday too | 2 |
| A few lines dated 4 weeks back | about 29 |

Two things follow from this:

- **A late line widens two builds.** The grace period makes the next build read the same line again, so it also starts from that day. The build after that is small again.
- **Aggregates are built incrementally only when every dataset they join is marked immutable.** That includes key-only joins and every table in a snowflaked chain. Other aggregates are rebuilt in full.

This is why the console works out the rewrite window before each build. It holds a wide window (default: more than 14 days or 50 M lines) for the night or for approval.

## What the data and model must have

What you need depends on the build type. Run `--check-model` first ([below](#confirm-the-build-type-before-the-first-build)): it reads the model and says which type it gives. Check the rest with the data owners before the first build.

**Every build type:**

1. **A deployed model and an API token.** The model is on AtScale on containers. The token's user has `aggregates_manage` (to trigger builds) and `aggregates_view` (to follow them).
2. **A load timestamp on the fact table.** A column set when each row lands. The console uses it to see each load and to keep its check queries bounded.
3. **Every fact key present in its dimension.** Load dimension rows before the fact rows that use them, or add stub rows for unknown keys. Otherwise the aggregate totals and the raw-table check disagree.

**Full builds** need nothing more in the model. Every build rebuilds every aggregate, so truncate-and-reload tables and dimensions that change in place are fine. Each build costs about as much as the first. The console needs `build.allow_full: true` in the config and `--allow-full` on the command line.

**Incremental builds (append or partition)** also need:

1. **An incrementally loaded fact table.** New and changed rows are appended or merged with the load timestamp. A table that is truncated and reloaded, or rebuilt by a view over changing sources, needs full builds.
2. **The load timestamp on every fact dataset.** Every fact dataset the aggregates read, and every query dataset built on one, names that column as its incremental indicator, with a grace of at least one load interval.
3. **Immutable dimensions.** Every dataset an aggregate joins is marked `immutable: true`, including key-only joins and every table in a snowflaked chain.
4. **A plan for dimension changes,** below.
5. **For partition mode:** a business date column as the aggregate partition column, and the partition setting in [Settings to apply](#settings-to-apply). Use it when lines can arrive late or change.

**Rolling builds (several facts)** also need `is_readiness_gated: true` on each fact to wait for, deployed with sml-cli 2026.12 or later. The console gates incremental builds only. See [Rolling builds](#rolling-builds-several-facts-one-batch).

### When a dimension table changes

Marking a dimension immutable tells AtScale it never changes in place. If one does change, the aggregates need a full build to pick up the new attributes for earlier periods. Pick one of these strategies:

| Strategy | How it works | Trade-off |
|---|---|---|
| Full model build after any dimension change | Watch the dimension tables' last-altered time (the same metadata check the scheduler uses for the fact) and run `isFullBuild=true` when one changes. | Exact. The full build costs the same as the first build. Schedule it for the night. |
| Change only by adding rows | Each change gets a new row and a new surrogate key (slowly changing dimension type 2), so existing rows never change. | Exact and cheap, but the load must be built this way. |
| Keep the dimension mutable and aggregate the fact alone | Leave the dimension unmarked. Aggregates that use only fact columns stay incremental; aggregates that join the dimension rebuild in full. | Exact. Joined aggregates cost more. |
| Full build on a schedule | Mark it immutable and run a full build weekly. | Earlier periods show the old attributes until the next full build. Agree this in writing with the data owners. |

## Confirm the build type before the first build

The tools read the model to learn how its aggregates are built, and you confirm it once before anything can trigger:

```powershell
python console.py --config sales-prod.yml --check-model
```

This reads the catalog export (`GET /v1/catalogs/{id}/export`) and the aggregate list. It prints, for each dataset, its incremental indicator, grace period, aggregate partition column and whether it is immutable. It then says which build type the model gives:

| The model has | Build type |
|---|---|
| No dataset with an incremental indicator | `full`: every build rebuilds every aggregate |
| An incremental indicator with an aggregate partition column | `partition`: rewrite from the oldest late business day |
| An incremental indicator without a partition column | `append`: add the rows since the watermark |

It also warns about joined datasets that are not immutable, aggregates that will not be built incrementally, and a grace period shorter than one load interval.

The partition setting (`aggregate.incrementalUpdate.partition.enabled`) is a model setting, not part of the export, so for partition mode it asks you whether the setting is on. Then you type `<catalog> <type>` to confirm. The answer goes into `runs/<name>/model_confirmed.json` with a fingerprint of those settings.

`--arm` is refused, and so is every trigger, while:

- nothing is confirmed
- the confirmed type differs from `build.mode` in the config
- the model's incremental settings have changed since the confirmation

## Settings to apply

Apply these before the first incremental build:

| Where | Setting | Value | Why |
|---|---|---|---|
| Model, fact dataset | `incremental: {column, grace_period}` | the load timestamp (`datetime`), and a grace of at least one load (3600 s for hourly loads) | Each build reads rows newer than the last watermark minus the grace. Every query dataset built on the fact must also select the indicator column. |
| Model, every dataset an aggregate joins | `immutable: true` | true | Aggregates that join a dataset not marked immutable are rebuilt in full. Mark a dimension immutable only if it never changes in place, or plan a full build when it does. |
| Model settings | `aggregate.incrementalUpdate.partition.enabled` | true | Turns on partition mode (rewrite from the oldest late day). Set it in Design Center and apply the settings. |
| Model settings, if the model has row security | `aggregate.create.securityDimensions.enabled` | true | Lets the engine build aggregates for queries that run under row security. |
| Global settings | `aggregates.creation.timeout` | above your longest backfill | A wide partition rewrite or a full build can take much longer than an hourly build. |
| Snowflake, service user or warehouse | `STATEMENT_TIMEOUT_IN_SECONDS`, `STATEMENT_QUEUED_TIMEOUT_IN_SECONDS` | at least the AtScale timeout | So long builds are not cancelled by Snowflake first. |
| Design Center, Query Mapping | Aggregate build role | the warehouse you want builds on | The console flags any build that ran on a different warehouse. System and user queries map separately. |
| Trigger call | `gracePeriodOverrides` | dataset name to seconds | Sent with every build from `build.grace_overrides` in the config. |

Something must call the build API after each load. `autorefresh.py` does that.

## What the console shows

All screenshots are of the demo data (`python demo/make_demo_runs.py`): invented loads and builds.

| Tab | What you see |
|---|---|
| Overview | Is the refresh healthy? The scheduler's state, next expected load, last decision, last build. A 24 h timeline shows one bar per load (height = lines, pink = holds late lines) above one bar per build. |
| Next build | The pre-build check: watermark, latest load, rewrite window (business days and lines, late lines counted apart), and past runs with a similar window. The trigger button is here. |
| Live build | Every aggregate in the running batch: status, start, duration, rows. |
| Warehouses | AtScale's query mapping (which warehouse serves builds, system and user queries) and what each build actually used. A build that ran off its mapped warehouse is flagged. |
| Run history | One row per build: duration, days rewritten, lines loaded and late lines, rows written, GB read, estimated credits, sums result, alerts. Charts of the last runs. |
| Checks | Background jobs: sums checks, statement fetches. |

Alerts fire for a failed aggregate, a sums mismatch, a build over twice the median time or data read, and a window over 3 days.

**Decisions.** Every scheduler decision with its reason. A rewrite window wider than usual gets a warning before the build starts.

![Decisions with rewrite-window warnings](docs/screenshots/2_decisions.png)

**Next build.** The pre-build check: what the next build will rewrite, and what similar builds cost before.

![Next build pre-check](docs/screenshots/3_next_build.png)

**Live build.** Each aggregate of the batch on one time axis, with rows written.

![Live build Gantt chart](docs/screenshots/4_live_build.png)

**Warehouses.** Where builds ran and what they cost, against AtScale's query mapping.

![Warehouses](docs/screenshots/5_warehouses.png)

**Run history.** Duration, business days rewritten and data read per build. The two late-line builds stand out at once.

![Run history charts](docs/screenshots/6_run_history_charts.png)

One row per build: lines loaded, late lines, rows written, GB read, credits, sums result and alerts.

![Run history table](docs/screenshots/7_run_history_table.png)

## How it follows loads and builds

The scheduler uses only the public AtScale v1 API and read-only warehouse queries.

1. **Waiting for a load.** It learns when the load usually commits, from the last 7 days of loads. From 30 s before that time it reads the fact table's metadata (`INFORMATION_SCHEMA.TABLES`: last-altered time and row count) every 20 s. If the load is over 20 min late it polls every 2 min, and it gives up on that hour after 55 min. Metadata reads don't scan the table.
2. **Load settled.** The load counts as finished when the row count is unchanged for 45 s.
3. **Pre-build check.** It runs two bounded queries on the fact table: the newest load stamp, and the lines loaded since the watermark minus the grace, by business day. Then it decides: build, hold or skip.
4. **Trigger.** `POST /v1/aggregates-batch/catalogs/{catalog}/models/{model}?isFullBuild=false` with the grace overrides from the config.
5. **Following the build.** Every 10 s it reads two calls:
   - `GET /v1/aggregates?catalogId=…`: each aggregate's latest instance and status.
   - `GET /v1/aggregates/instances?catalogId=…&batchId=…`: every instance in the batch, failed ones included.

   The batch is done when no aggregate is new, in progress or built but not yet active. It has failed when every instance in the batch has failed. The scheduler gives up after 2 h.
6. **After the build.** It fetches the batch's write statements from Snowflake query history and runs the sums check, if one is configured.

After two failed or mismatched builds in a row, it pauses itself.

## Warehouse readers

The pre-build check, the load timeline and the build statements need read-only SQL on the warehouse. All of it lives in `warehouse.SnowflakeSQL`; a reader only runs the SQL. Set one in `warehouse.reader`:

| Reader | What it does |
|---|---|
| `none` | No warehouse reads. The scheduler sees a simulated load on a timer, and the console shows the loads the scheduler logged. |
| `snowflake` | Connects with `snowflake-connector-python` and key-pair authentication (`pip install snowflake-connector-python cryptography`). Settings go in `warehouse.snowflake`; the private key file's path comes from the environment variable it names. Not yet tested against a live account. |
| `atscale_sample` | Runs the SQL through AtScale's own warehouse connection, so no separate Snowflake login is needed. It uses the data-preview route that Design Center calls (`POST /api/data-sources/conn/<connection>/query/sample`), which is not part of AtScale's documented public API and can change without notice. It needs a session bearer token, not the API token: put one in the environment variable `warehouse.atscale_sample.bearer_env` names. How to get one is not covered here. The route returns at most 10 rows a call. |
| `plugin:<module>:<Class>` | Your own subclass of `warehouse.SnowflakeSQL` that implements `run(sql)`, for example one that runs SQL through another service. Its settings go in `warehouse.options`. |

For the `snowflake` reader, use a dedicated read-only role that can:

- read the fact table and the dimension tables you watch
- read `INFORMATION_SCHEMA` in those databases and in the aggregate schema
- see the AtScale service user's queries in `INFORMATION_SCHEMA.QUERY_HISTORY`, for the build statements

Each query packs its whole result into one row as a JSON array, so a reader that can return only a few rows per call still works:

```sql
select array_agg(object_construct('d', d, 'n', n)) within group (order by d)::string
from (select SALE_DATE::date d, count(*) n from FACT_SALES where LOADED_AT > '…' group by 1)
```

The build statements give the rewrite window actually used, the warehouse each build really ran on, and the estimated credits.

## Setup

You need Python 3.9 or later and PyYAML (`pip install pyyaml`), or write the config as JSON instead. `psutil` is optional; it shows whether the scheduler process is alive.

1. Copy `config.example.yml` to a file of your own, for example `sales-prod.yml`, and fill it in. Keep it out of the repo.
2. Set two user environment variables named in the config: the engine URL and an AtScale API token (Design Center, user icon, API Token). On Windows:

   ```powershell
   [Environment]::SetEnvironmentVariable("ATSCALE_SALESPROD_API_URL", "https://atscale.example.com", "User")
   ```

   Set the token the same way from a prompt that hides input. Never paste it on a command line or into the config.
3. In the model: set the fact dataset's incremental indicator to the load timestamp, set its grace period, turn on partition mode if lines can arrive late, and make the joined dimensions immutable.
4. Optional: set up a warehouse reader (above).

## Running it

```powershell
python autorefresh.py --selftest
```

This is an offline test of the decision rules, the catalog guard and two scheduler cycles on the mock. It must print `selftest PASSED`.

```powershell
python console.py --target mock
```

This opens the console against a simulated engine, with no network. To fill it with a day of invented history (the data in the screenshots), run `python demo/make_demo_runs.py` first. To watch the scheduler work live, run `python autorefresh.py --target mock --arm --mock-every 60` for a few minutes instead.

```powershell
python console.py --config sales-prod.yml
```

This opens the console read-only against the real engine. Add `--arm` to unlock the trigger button. Options: `--port 8765`, `--poll 10`, `--credit-price 3.0 --currency EUR`.

```powershell
python autorefresh.py --config sales-prod.yml
```

This runs the scheduler in watch-only mode: it records what it would do. Run `--check-model` first, and run watch-only for a day before adding `--arm`.

Control files in `runs/<name>/auto/`: `PAUSE` (the console's Pause button), `APPROVE` (build the next held build once), `STOP` (exit cleanly).

To run it unattended, start the scheduler at logon with Windows Task Scheduler, or as a systemd service on a small Linux VM. Serve the console on 127.0.0.1 and reach it through an SSH tunnel.

## Safety rules

- **One catalog.** The tools read and build only `catalog.name` (and `catalog.id` if pinned). Catalogs in `catalog.refuse` are refused by name and id.
- **Confirmed build type.** Nothing triggers until a person has confirmed the build type read from the model (`--check-model`). A changed model needs a new confirmation.
- **Incremental unless full is allowed twice.** The incremental trigger hard-codes `isFullBuild=false`. A full build needs `build.allow_full: true` in the config and `--allow-full` on the command line, and in the console you type `FULL <catalog>`.
- **Read-only by default.** The console triggers only with `--arm`, after a pre-build check, a click, a confirm dialog and the typed catalog name. The scheduler triggers only with `--arm`, and never while another build runs or inside the blackout window.
- **Bounded reads.** Every fact-table query is bounded by the load-stamp column. Waiting for a load reads metadata only.
- **Secrets.** The AtScale token, the bearer token for `atscale_sample`, and the Snowflake key's path and passphrase, are read in-process from the variables the config names. The token goes only into the Authorization header, and never into a file, a log, the browser or a command line.
- **Local only.** The console listens on 127.0.0.1 and refuses other Host headers.

## Build types and dimension changes

The same loop (wait for the load, decide, trigger, follow, verify, record) runs for three build types. Set `build.mode` in the config and confirm it with `--check-model`.

| `build.mode` | What a build does | How the scheduler decides | Tested |
|---|---|---|---|
| `partition` | Rewrites from the oldest late business day | Predicts the days to rewrite; holds a window over 14 days or 50 M lines for the night or approval | AtScale on containers, mock and selftest |
| `append` | Adds rows whose load stamp is newer than the watermark minus the grace | Holds over 50 M lines; warns that late lines count only if their load stamp is new | Mock and selftest |
| `full` | Rebuilds every aggregate (`isFullBuild=true`) | Builds after each load; needs `allow_full` and `--allow-full` | Mock and selftest |

**Dimension changes.** List the dimension tables in `dimensions.watch`. Before each decision the scheduler reads their last-altered time (metadata only). When one changes:

- `on_change: alert` (default): the console shows a warning that earlier periods keep the old attributes until a full build.
- `on_change: full`: the next build is a full build, which needs `build.allow_full` and `--allow-full`. Without them it records "would build" and alerts.

Choose the strategy with the data owners first (see [When a dimension table changes](#when-a-dimension-table-changes)).

## Rolling builds (several facts, one batch)

Use rolling builds when a model has several fact tables that load at different times, and you want one build per cycle that
waits for all of them. Each build is a gated batch: the engine starts it, holds it until every readiness-gated dataset is marked
ready, and builds whatever is still waiting when `rolling.wait_minutes` runs out.

**What the model needs.** Set `is_readiness_gated: true` on each fact dataset that the batch must wait for (SML catalog
version 1.9), and deploy with sml-cli 2026.12 or later. An earlier sml-cli drops the flag without an error; the console's
pre-build check and `--check-model` read the deployed model and refuse to start if the flag is missing.

**Settings.**

```yaml
rolling:
  enabled: true
  wait_minutes: 60            # after this the engine builds everything anyway
  late_after_minutes: 45      # a gated dataset not ready by then is late (default: 3/4 of wait_minutes)
  on_late: prompt             # prompt | wait | build
  main_dataset: fact_sales    # the gated dataset of fact.table: signalled when the scheduler sees its load
  datasets:
    fact_returns: {table: SALES_DB.CORE.FACT_RETURNS}   # watched through metadata and signalled when it changes
    fact_budget: {}                                       # no table: a ready call, Mark ready in the console, or the timeout
  ready_max_age_minutes: 60   # a ready call older than this when a batch could use it is ignored (default: wait_minutes)
```

**How a cycle runs.**

1. Before the main load is due, the scheduler starts a gated batch. It must start first: the engine drops a ready signal that
   arrives before the batch is waiting.
2. When the scheduler sees a dataset's table change, and the change has settled, it marks that dataset ready. The aggregates of
   that dataset build at once.
3. Built aggregates wait as "built, waiting to go live". They all go live together when the whole batch ends, so queries
   never mix new and old facts.
4. If a dataset is still not ready at `late_after_minutes`, `on_late` decides what happens next:
   - `prompt`: the console shows the operator two choices. **Keep waiting** leaves the batch to finish when the data
     arrives, or at the timeout. **Build what is ready** marks the late datasets ready now; their aggregates build with
     the data that is there.
   - `wait`: the batch waits.
   - `build`: the scheduler marks the late datasets ready itself.
5. The batch is recorded like any build. A dataset that nobody marked ready is reported as "built on the timeout". The
   console keeps its own record of who marked each dataset ready (`runs/<name>/signals.jsonl`). It does not use the
   engine's status for this, because after a timeout the engine reports every dataset as ready.

**Ready calls from the load process.** The load job can say "this fact has landed" itself, at any time, without
knowing whether a batch is waiting yet. The console records the call; a batch waiting for that fact now uses it at once,
and otherwise the next gated batch to start replays it as soon as it parks. This avoids the lost-signal trap: the engine
drops a ready signal that arrives before the batch is waiting, but a ready call is kept. Two ways to make the call:

```
python console.py --config sales-prod.yml --ready fact_budget --by budget_load --note "load 2026-12-16 06:00"
```

needs no running console and no engine: it only writes `runs/<name>/ready.json`. Or, from the machine the console runs on:

```
curl -X POST http://127.0.0.1:8765/api/ready -H "X-Console: 1" -H "Content-Type: application/json" \
     -d '{"dataset": "fact_budget", "by": "budget_load"}'
```

The console signals at once only when started with `--arm`; the scheduler (armed) replays calls on every poll of a
waiting batch. Rules:

- One call releases one batch. A call that arrives while a batch is already building counts for that batch, not the
  next one.
- A call older than `ready_max_age_minutes` when a batch could use it expires, so an old load never releases a later
  batch before that batch's own load.
- Only datasets named in `rolling.main_dataset` or `rolling.datasets` are accepted. Add a fact the scheduler cannot
  watch as `name: {}`.
- If both a ready call and the table watch cover the same fact, the first one signals; the other is then marked used.
- `GET /api/ready` lists the calls and which batch used each. The Live build panel shows calls not used yet, and a fact
  released by a call shows `<who> (ready call)`.

**What to expect.**

- While a batch waits, the engine refuses any other build on the model. The trigger button stays locked.
- If one aggregate in the batch fails, the whole batch fails and nothing in it goes live. The console raises a critical
  alert as soon as an aggregate fails, so you can decide whether to wait for the other datasets.
- Gating applies to every aggregate in the batch that reads a gated dataset: user-defined and system-generated alike.
- A dataset whose aggregates are all blocked is left out of the batch's gate.
- In the Live build panel, each gated dataset shows as not ready, ready (and who marked it), or timed out. Each one that
  is not ready has a **Mark ready** button (needs `--arm`).
- Manual builds from the console are gated when `rolling.enabled` is true. Full builds are never gated.

Try it with no engine: `python console.py --target mock --mock-rolling` and `python autorefresh.py --target mock --mock-rolling --arm`
(the two mock engines are separate, so use the console's Trigger and Mark ready buttons to watch a gate on its own).

## Files

| File | What it does |
|---|---|
| `config.py`, `config.example.yml` | Settings per environment and their checks |
| `engine.py` | AtScale v1 calls, the catalog guard, the incremental, gated and full triggers, dataset readiness, the mock engine |
| `rolling.py` | Reads a gated batch, marks datasets ready, keeps the console's record of who marked what, keeps and replays ready calls |
| `modelcheck.py` | Reads the model's incremental settings, asks you to confirm the build type, and blocks triggers until you do |
| `warehouse.py` | The warehouse checks as Snowflake SQL (load stamps, rewrite window, metadata, build statements) and the readers |
| `autorefresh.py` | The scheduler: wait for a load, decide, trigger, follow, verify, record |
| `console.py`, `static/` | The web console |
| `history.py` | Run history, estimated credits, alerts |
| `demo/make_demo_runs.py` | Writes a day of invented loads and builds into `runs/mock/` for demos |
| `docs/screenshots/` | The screenshots in this README |
| `runs/<name>/` | What the tools write: one JSON file per build, statements, sums checks, the scheduler's logs |

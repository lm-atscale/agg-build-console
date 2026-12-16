"use strict";
// Incremental build console front end. Talks only to this console's own /api on 127.0.0.1. No tokens here.

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const S = { status: null, live: null, hist: null, pre: null, sel: null, showEngine: false, pollT: null,
  histN: +(localStorage.getItem("histN") ?? 10) };   // run-history charts: last N runs (0 = all)

async function api(path, body) {
  const opt = body === undefined ? {} : { method: "POST", headers: { "Content-Type": "application/json", "X-Console": "1" }, body: JSON.stringify(body) };
  const r = await fetch(path, opt);
  const j = await r.json().catch(() => ({ error: "bad response " + r.status }));
  if (!r.ok) throw new Error(j.error || ("HTTP " + r.status));
  return j;
}

// ---------------------------------------------------------------- formatting
function fmtS(s) {
  if (s == null || isNaN(s)) return "–";
  s = Math.round(s);
  if (s < 120) return s + " s";
  if (s < 7200) return Math.floor(s / 60) + " min " + String(s % 60).padStart(2, "0") + " s";
  return (s / 3600).toFixed(1) + " h";
}
const fmtAxisS = (s) => (s < 60 ? s + " s" : s < 3600 ? s / 60 + " min" : s / 3600 + " h");
const fmtN = (n) => (n == null || n === "" ? "–" : Number(n).toLocaleString("en-GB"));
const fmtCr = (c) => (c == null ? "–" : Number(c).toFixed(c < 1 ? 3 : 2));
function fmtCost(est) {
  if (!est) return "–";
  const cur = est.currency ? est.currency + " " : "";
  return est.cost != null ? `${fmtCr(est.credits)} cr · ${cur}${est.cost.toFixed(2)}` : `${fmtCr(est.credits)} cr`;
}
const fmtGB = (g) => (g == null ? "–" : (g >= 1000 ? (g / 1000).toFixed(2) + " TB" : Number(g).toFixed(g < 10 ? 1 : 0) + " GB"));
// Times: the business's time zone (schedule.timezone in the config) first, UTC beside in smaller text.
let TZ = "UTC";
const mkFmt = (tz) => new Intl.DateTimeFormat("en-GB", { timeZone: tz, year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23", timeZoneName: "short" });
let TZF = mkFmt(TZ);
function tzParts(d) { const o = {}; TZF.formatToParts(d).forEach((x) => { o[x.type] = x.value; }); return o; }
const p2 = (x) => String(x).padStart(2, "0");
function fmtT(iso, withDate = true, plain = false) {
  if (!iso) return "–";
  const d = new Date(iso);
  if (isNaN(d)) return esc(iso);
  const o = tzParts(d);
  const s = (withDate ? `${o.year}-${o.month}-${o.day} ` : "") + `${o.hour}:${o.minute}:${o.second} ${o.timeZoneName}`;
  return plain ? s : s + `<span class="utc">${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())}</span>`;
}
const fmtHM = (iso) => { if (!iso) return "–"; const o = tzParts(new Date(iso)); return `${o.hour}:${o.minute}`; };
const short = (b) => (b ? String(b).slice(0, 8) : "–");
function chip(level, text) { return `<span class="chip ${level}">${esc(text)}</span>`; }
function statusChip(st) {
  const s = (st || "").toLowerCase();
  if (["active"].includes(s)) return chip("good", s);
  if (s === "done") return chip("busy", "built, waiting to go live");
  if (["inprogress", "in_progress", "new", "pending", "building", "running", "queued", "done"].includes(s)) return chip("busy", s);
  if (["failed", "error", "cancelled", "canceled", "blocked"].includes(s)) return chip("critical", s);
  return chip("neutral", s || "none");
}
function table(cols, rows, opts = {}) {
  // a column marked hideEmpty is left out when no row has a value in it, so wide tables fit the page
  if (rows.length) cols = cols.filter((c) => !c.hideEmpty || rows.some((r) => { const v = c.f(r); return v !== "–" && v !== "" && v != null; }));
  const th = cols.map((c) => `<th class="${c.num ? "num" : ""}">${esc(c.h)}</th>`).join("");
  const tr = rows.map((r, i) => {
    const cls = [opts.click ? "click" : "", opts.rowClass ? opts.rowClass(r) : ""].join(" ");
    return `<tr class="${cls}" data-i="${i}">` + cols.map((c) => `<td class="${c.num ? "num" : ""} ${c.wrap ? "wrap" : ""}">${c.f(r)}</td>`).join("") + "</tr>";
  }).join("");
  return `<table><thead><tr>${th}</tr></thead><tbody>${tr || `<tr><td colspan="${cols.length}" class="muted">nothing yet</td></tr>`}</tbody></table>`;
}

// ---------------------------------------------------------------- tooltip
const tip = $("tip");
function showTip(e, html) { tip.innerHTML = html; tip.style.display = "block"; moveTip(e); }
function moveTip(e) {
  const w = tip.offsetWidth, h = tip.offsetHeight;
  let x = e.clientX + 14, y = e.clientY + 14;
  if (x + w > innerWidth - 8) x = e.clientX - w - 14;
  if (y + h > innerHeight - 8) y = e.clientY - h - 14;
  tip.style.left = x + "px"; tip.style.top = y + "px";
}
function hideTip() { tip.style.display = "none"; }
function bindTips(root, getHtml, onClick) {
  root.querySelectorAll("[data-tip]").forEach((el) => {
    el.addEventListener("mouseenter", (e) => showTip(e, getHtml(el.dataset.tip)));
    el.addEventListener("mousemove", moveTip);
    el.addEventListener("mouseleave", hideTip);
    if (onClick) el.addEventListener("click", () => onClick(el.dataset.tip));
  });
}

// ---------------------------------------------------------------- charts (hand-made SVG, one axis each)
function niceMax(v) {
  if (!v || v <= 0) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}
const TIME_STEPS = [10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600];
function ticks(vmax, steps) {
  const want = vmax / 3;
  let step = steps ? steps.find((s) => s >= want) || steps[steps.length - 1] : niceMax(want);
  if (!vmax) step = steps ? steps[0] : 1;
  const top = Math.max(step, Math.ceil(vmax / step) * step);
  const out = [];
  for (let v = 0; v <= top + 1e-9; v += step) out.push(v);
  return { top, out };
}
// An SVG wider than its box goes in a sideways scroller. widthPct > 100 makes it wider than the box (same viewBox, so text
// keeps its size). On re-render the scroller stays at the right (newest) end, or where the user scrolled to.
function scrollSvg(el, head, svg, widthPct) {
  const old = el.querySelector(".hscroll");
  const atEnd = !old || old.scrollLeft + old.clientWidth >= old.scrollWidth - 4, prev = old ? old.scrollLeft : 0;
  const sized = widthPct > 100 ? svg.replace("<svg ", `<svg style="width:${widthPct.toFixed(1)}%" `) : svg;
  el.innerHTML = head + `<div class="hscroll">${sized}</div>`;
  const sc = el.querySelector(".hscroll");
  sc.scrollLeft = atEnd ? sc.scrollWidth : prev;
}
function barChart(el, title, sub, items, valueOf, labelOf, fmt, selKey, steps) {
  const n0 = Math.max(items.length, 1), W = Math.max(400, Math.round((400 * n0) / 12)), H = 190, L = 50, R = 8, T = 18, B = 30;
  const vals = items.map(valueOf);
  const tk = ticks(Math.max(0, ...vals.filter((v) => v != null)), steps);
  const max = tk.top;
  const pw = W - L - R, ph = H - T - B, n = Math.max(items.length, 1);
  const bw = Math.min(42, (pw / n) - 4);
  // label only what stands out (the last bar, the largest, and bars well above the median) so labels never collide
  const sorted = vals.filter((v) => v != null).sort((a, b) => a - b), med = sorted.length ? sorted[Math.floor(sorted.length / 2)] : 0;
  const top = sorted.length ? sorted[sorted.length - 1] : 0, lastI = vals.length - 1;
  const showVal = (i) => vals[i] != null && (n <= 6 || i === lastI || vals[i] === top || vals[i] > 2 * med);
  let g = "";
  for (const tv of tk.out) {
    const y = T + ph - (ph * tv) / max;
    g += `<line class="grid" x1="${L}" x2="${W - R}" y1="${y}" y2="${y}"/><text x="${L - 6}" y="${y + 4}" text-anchor="end">${esc(fmt(tv, true))}</text>`;
  }
  g += `<line class="axis" x1="${L}" x2="${W - R}" y1="${T + ph}" y2="${T + ph}"/>`;
  items.forEach((it, i) => {
    const v = vals[i];
    const cx = L + (pw * (i + 0.5)) / n, x = cx - bw / 2;
    const key = it.batch || it.evidence || String(i);
    if (v != null) {
      const h = Math.max(1, (ph * v) / max), y = T + ph - h, r = Math.min(4, bw / 2, h);
      const cls = "bar" + (key === selKey ? " sel" : "");
      g += `<path class="${cls}" d="M${x},${T + ph} V${y + r} Q${x},${y} ${x + r},${y} H${x + bw - r} Q${x + bw},${y} ${x + bw},${y + r} V${T + ph} Z"/>`;
      if (showVal(i)) g += `<text class="val" x="${cx}" y="${y - 4}" text-anchor="middle">${esc(fmt(v))}</text>`;
    } else {
      g += `<text x="${cx}" y="${T + ph - 4}" text-anchor="middle">n/a</text>`;
    }
    g += `<text x="${cx}" y="${T + ph + 14}" text-anchor="middle">${esc(labelOf(it))}</text>`;
    g += `<rect class="hit" data-tip="${esc(key)}" x="${L + (pw * i) / n}" y="${T}" width="${pw / n}" height="${ph + 18}"/>`;
  });
  // about 12 bars fit the box; more bars widen the chart and scroll sideways
  scrollSvg(el, `<div class="ctitle">${esc(title)}</div><div class="csub">${esc(sub)}</div>`,
    `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(title)}">${g}</svg>`, (100 * n) / 12);
}

function gantt(el, aggs, opts = {}) {
  const rows = aggs.filter((a) => a.start);
  if (!rows.length) { el.innerHTML = `<p class="muted small">${esc(opts.empty || "No aggregate timings for this batch.")}</p>`; return; }
  const now = Date.now();
  const t0 = Math.min(...rows.map((a) => Date.parse(a.start)));
  const ends = rows.map((a) => (a.end ? Date.parse(a.end) : now));
  const t1 = Math.max(...ends, t0 + 1000);
  const span = (t1 - t0) / 1000;
  const W = 900, rowH = 22, L = 230, R = 70, T = 22, H = T + rows.length * rowH + 24;
  const pw = W - L - R, x = (t) => L + (pw * (t - t0)) / (t1 - t0);
  let g = "";
  const step = niceMax(span / 6);
  for (let s = 0; s <= span + 0.001; s += step) {
    const xx = L + (pw * s) / span;
    g += `<line class="grid" x1="${xx}" x2="${xx}" y1="${T - 4}" y2="${H - 22}"/><text x="${xx}" y="${H - 8}" text-anchor="middle">+${esc(fmtS(s))}</text>`;
  }
  rows.forEach((a, i) => {
    const y = T + i * rowH, s = Date.parse(a.start), e = a.end ? Date.parse(a.end) : now;
    const live = !a.end, fail = ["failed", "error", "cancelled", "canceled"].includes((a.status || "").toLowerCase());
    const waiting = (a.status || "").toLowerCase() === "new";   // a gated batch sets a start time on instances that still wait
    const bx = x(s), bw = Math.max(2, x(e) - bx);
    g += `<text x="${L - 8}" y="${y + 15}" text-anchor="end">${esc(String(a.label).slice(0, 34))}</text>`;
    g += `<rect class="bar ${live && !waiting ? "live" : ""} ${waiting ? "wait" : ""} ${fail ? "fail" : ""}" x="${bx}" y="${y + 4}" width="${bw}" height="${rowH - 8}" rx="3"/>`;
    g += `<text class="val" x="${bx + bw + 5}" y="${y + 15}">${esc(fmtS((e - s) / 1000))}${fail ? " failed" : waiting ? " waiting" : live ? " running" : ""}</text>`;
    g += `<rect class="hit" data-tip="${i}" x="0" y="${y}" width="${W}" height="${rowH}"/>`;
  });
  if (rows.some((a) => !a.end)) g += `<line class="now" x1="${x(now)}" x2="${x(now)}" y1="${T - 6}" y2="${H - 22}"/>`;
  el.innerHTML = (opts.title ? `<div class="ctitle">${esc(opts.title)}</div>` : "") +
    `<div class="csub">${esc(opts.sub || "")} Start ${fmtT(new Date(t0).toISOString())}, span ${fmtS(span)}.</div>` +
    `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="aggregate build timeline">${g}</svg>`;
  bindTips(el, (i) => {
    const a = rows[+i];
    return `<b>${esc(a.label)}</b><br>status ${esc(a.status)}<br>start ${fmtT(a.start)}<br>end ${a.end ? fmtT(a.end) : "running"}<br>rows ${fmtN(a.rows)}`;
  });
}

// ---------------------------------------------------------------- header
async function loadStatus() {
  const s = S.status = await api("/api/status");
  if (s.timezone && s.timezone !== TZ) { TZ = s.timezone; TZF = mkFmt(TZ); }
  const nm = s.catalog_name || "catalog";
  document.querySelectorAll(".cat-name").forEach((e) => { e.textContent = nm; });
  const tb = $("target-badge");
  tb.textContent = s.target === "live" ? s.profile : "mock engine";
  tb.className = "badge " + s.target;
  const mb = $("mode-badge");
  mb.textContent = ({ partition: "partition incremental", append: "append incremental", full: "full builds" })[s.mode] || "builds";
  mb.title = "build.mode in the config; confirmed against the model with --check-model";
  const ro = s.rolling || {};
  if (ro.enabled) { mb.textContent += " · rolling"; mb.title += `. Rolling builds: each build is a gated batch that waits up to ${ro.wait_minutes} min for every gated dataset`; }
  const lb = $("lock-badge");
  lb.textContent = s.armed ? "trigger armed" : "trigger locked";
  lb.className = "badge" + (s.armed && s.target === "live" ? " armed" : "");
  lb.title = s.armed ? "Trigger needs a pre-build check, a click, a confirm dialog and the typed catalog name" : "Start the console with --arm to unlock";
  const c = s.catalog;
  $("hdr-meta").innerHTML = c
    ? `catalog <b>${esc(c.name)}</b> <span class="mono">${esc(c.id)}</span> · model ${esc(c.model)} · ${esc(s.host)} · engine ${esc(s.version)}`
    : `<span class="err">${esc(s.catalog_error || "catalog not available")}</span> · ${esc(s.host)}`;
}
function tickClock() { const d = new Date(), o = tzParts(d); $("clock").innerHTML = `${o.hour}:${o.minute}:${o.second} ${o.timeZoneName}<br><span class="utc">${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())} UTC</span>`; }
tickClock(); setInterval(tickClock, 1000);

// ---------------------------------------------------------------- next build (pre-build check)
async function loadPreflight(refresh) {
  $("btn-check").disabled = true;
  $("next-why").textContent = refresh ? "Checking (engine status, and with a warehouse reader two bounded queries on the fact table)…" : "Loading…";
  try {
    S.pre = await api("/api/preflight" + (refresh ? "?refresh=1" : "?peek=1"));
  } catch (e) {
    S.pre = { error: e.message, can_trigger: false, why_locked: e.message };
  }
  $("btn-check").disabled = false;
  renderPreflight();
}
function renderPreflight() {
  const p = S.pre || {};
  const w = p.window, wm = p.watermark || {};
  $("btn-trigger").disabled = !p.can_trigger;
  $("btn-trigger").title = p.why_locked || "";
  $("next-why").innerHTML = (p.error ? `<span class="err">${esc(p.error)}</span> ` : "") +
    (p.why_locked ? "Trigger: " + esc(p.why_locked) + ". " : "Trigger available. ") +
    (p.checked_utc ? "Checked " + fmtT(p.checked_utc) + " UTC." : "") + (p.mock ? " Mock values." : "") + (p.note ? " " + esc(p.note) + "." : "");
  const tile = (k, v, s) => `<div class="tile"><div class="k">${esc(k)}</div><div class="v">${v}</div><div class="s">${s || ""}</div></div>`;
  $("next-tiles").innerHTML =
    tile("Watermark (newest load the last build saw)", esc(wm.value || "–"), esc(wm.how || "") + (wm.batch ? " · batch " + short(wm.batch) : "")) +
    tile("Latest load", esc(p.latest_load || "–"), p.latest_load && wm.value && p.latest_load <= wm.value ? "no new load since the last build" : "newest " + esc((S.status.fact || {}).load_ts || "load stamp")) +
    tile("Rewrite window", w ? `${w.days} day${w.days === 1 ? "" : "s"}` : "–", w ? `business days ${esc(w.from)} to ${esc(w.to)}` : p.note ? "not checked on this target" : "run the pre-build check") +
    tile("Lines in the window", w ? fmtN(w.lines) : "–", w ? `${fmtN(w.late_lines)} for business days before yesterday` : "") +
    tile("Aggregates in progress", p.busy ? (p.busy.length ? String(p.busy.length) : "0") : "–", p.busy && p.busy.length ? esc(p.busy.join(", ")) : "a trigger is refused while any are");
  const y = new Date(Date.now() - 864e5).toISOString().slice(0, 10);
  $("next-days").innerHTML = table(
    [{ h: "Business day", f: (r) => esc(r.d) }, { h: "Lines", num: true, f: (r) => fmtN(r.n) }, { h: "", f: (r) => (r.d < y ? chip("warning", "late") : "") }],
    p.days || [], { rowClass: (r) => (r.d < y ? "late" : "") });
  $("next-similar").innerHTML = table(
    [{ h: "Run", f: (r) => esc(r.source) }, { h: "Days rewritten", num: true, f: (r) => fmtN(r.days) }, { h: "Duration", num: true, f: (r) => fmtS(r.duration_s) }, { h: "GB read", num: true, f: (r) => fmtGB(r.gb) }],
    p.similar || []);
}

// ---------------------------------------------------------------- trigger dialog
const dlg = $("dlg");
$("btn-trigger").addEventListener("click", async () => {
  await loadPreflight(true);          // always a fresh check right before the dialog
  const p = S.pre;
  if (!p || !p.can_trigger) return;
  const w = p.window, c = p.catalog || {}, sim = (p.similar || [])[0];
  $("dlg-body").innerHTML = `
    <div class="kv">
      <div>Target</div><div><b>${esc(S.status.target)}</b> · ${esc(S.status.host)}</div>
      <div>Catalog</div><div><b>${esc(c.name)}</b> <span class="mono">${esc(c.id)}</span></div>
      <div>Model</div><div>${esc(c.model)} <span class="mono">${esc(c.model_id)}</span></div>
      <div>Build type</div><div><b>incremental${(S.status.rolling || {}).enabled ? ", gated" : ""}</b> (isFullBuild=false${(S.status.rolling || {}).enabled ? `, isDataReady=true, waits up to ${S.status.rolling.wait_minutes} min` : ""}), ${Object.keys(S.status.grace || {}).length ? "grace " + Object.entries(S.status.grace).map(([k, v]) => `${v} s on ${esc(k)}`).join(", ") : "model grace periods"}</div>
      <div>Watermark</div><div>${esc((p.watermark || {}).value || "–")}</div>
      <div>Latest load</div><div>${esc(p.latest_load || "–")}</div>
      <div>Expected window</div><div>${w ? `<b>${w.days} business day(s), ${esc(w.from)} to ${esc(w.to)}</b>; ${fmtN(w.lines)} lines, ${fmtN(w.late_lines)} late` : "not known on this target"}</div>
      <div>Similar past run</div><div>${sim ? `${esc(sim.source)}: ${sim.days} days, ${fmtS(sim.duration_s)}, ${fmtGB(sim.gb)}` : "none"}</div>
    </div>
    ${(S.status.rolling || {}).enabled ? `<div class="warnbox">Rolling build: the batch waits until each gated dataset (${esc(((p.rolling || {}).gated_datasets || []).join(", "))}) is marked ready, here or by the scheduler, or until ${S.status.rolling.wait_minutes} min pass. Nothing goes live until the whole batch ends, and one failed aggregate fails the whole batch.</div>` : ""}
    ${w && w.days > (S.status.alerts || {}).window_days ? `<div class="warnbox">This build rewrites ${w.days} business days. Expect it to take longer and read more than a normal hourly build.</div>` : ""}`;
  $("dlg-typed").value = ""; $("dlg-go").disabled = true; $("dlg-err").textContent = "";
  $("dlg-full-row").hidden = !S.status.allow_full; $("dlg-full").checked = false; dlgMode();
  dlg.showModal();
});
function dlgWant() { return ($("dlg-full").checked ? "FULL " : "") + (S.status.catalog_name || ""); }
function dlgMode() {
  const f = $("dlg-full").checked;
  $("dlg-title").textContent = f ? "Start a FULL build?" : "Start an incremental build?";
  $("dlg-go").textContent = f ? "Start full build" : "Start incremental build";
  $("dlg-want").textContent = dlgWant();
  $("dlg-go").disabled = $("dlg-typed").value.trim() !== dlgWant();
}
$("dlg-full").addEventListener("change", dlgMode);
$("dlg-typed").addEventListener("input", () => { $("dlg-go").disabled = $("dlg-typed").value.trim() !== dlgWant(); });
$("dlg-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  if (e.submitter && e.submitter.value === "cancel") { dlg.close(); return; }
  $("dlg-go").disabled = true;
  try {
    const r = await api("/api/trigger", { confirm: S.pre.confirm, typed: $("dlg-typed").value, full: $("dlg-full").checked });
    dlg.close();
    $("live-state").innerHTML = chip("busy", "triggered batch " + short(r.batch));
    pollLive(true);
  } catch (err) {
    $("dlg-err").textContent = err.message;
  }
});
$("dlg-cancel").addEventListener("click", (e) => { e.preventDefault(); dlg.close(); });
$("btn-check").addEventListener("click", () => loadPreflight(true));

// ---------------------------------------------------------------- rolling builds: the gate of the latest batch
function renderGate(G, err, R) {
  const el = $("live-gate");
  const calls = (R || []).length ? `<div class="gate-calls">Not used yet: ready call${R.length > 1 ? "s" : ""} for ${R.map((r) =>
    esc(`${r.dataset} (${r.by} ${fmtT(r.t, false, true)})`)).join(", ")}. The next batch to wait for the dataset uses it; a call that arrives while a batch builds counts for that batch.</div>` : "";
  if (!G) { el.hidden = !err && !calls; el.innerHTML = (err ? `<span class="err">gate: ${esc(err)}</span>` : "") + calls; return; }
  el.hidden = false;
  const armed = S.status && S.status.armed;
  const head = G.parked
    ? `<b>Waiting for data.</b> ${G.inst_waiting} aggregate(s) not started, ${G.inst_started} building or built.${G.built_waiting.length ? ` ${G.built_waiting.length} built, waiting to go live with the rest.` : ""}`
    : G.ended ? `<b>Gated batch ${esc(G.status)}.</b>${G.timed_out.length ? ` Built on the timeout for ${esc(G.timed_out.join(", "))} (never marked ready).` : ""}`
    : `<b>Gate released.</b> Building; nothing goes live until every aggregate has built.`;
  const fail = G.failed.length ? " " + chip("critical", `${G.failed.join(", ")} failed: the whole batch will fail and nothing in it goes live`) : "";
  const ds = G.datasets.filter((d) => d.gated).map((d) => {
    const lvl = d.timed_out ? "warning" : d.status === "NotReady" ? "neutral" : "good";
    const txt = d.timed_out ? `${d.name}: timed out` : d.status === "NotReady" ? `${d.name}: not ready` : `${d.name}: ready${d.signalled_by ? " (" + d.signalled_by + " " + fmtT(d.signalled_utc, false, true) + ")" : ""}`;
    const btn = G.parked && d.status === "NotReady" && armed ? ` <button data-ds="${esc(d.name)}">Mark ready</button>` : "";
    return `<span class="ds">${chip(lvl, txt)}${btn}</span>`;
  }).join("");
  const all = G.parked && G.pending.length > 1 && armed ? ` <button id="btn-gate-all" class="primary">Build what is ready</button>` : "";
  el.innerHTML = `<div class="gate-head">${head}${fail}</div>${ds}${all}${calls}`;
  el.querySelectorAll("button[data-ds]").forEach((b) => b.addEventListener("click", () => gateSignal({ dataset: b.dataset.ds }, G.batch)));
  const ba = $("btn-gate-all");
  if (ba) ba.addEventListener("click", () => gateSignal({ all: true }, G.batch));
}
async function gateSignal(what, batch) {
  const msg = what.all
    ? "Mark every pending dataset ready now? Their aggregates build with the data that is there, and the batch then goes live."
    : `Mark ${what.dataset} ready now? Its aggregates build with the data that is there now.`;
  if (!confirm(msg)) return;
  try {
    const r = await api("/api/signal", Object.assign({ batch }, what));
    const miss = r.signals.filter((s) => !s.reached).map((s) => s.dataset);
    if (miss.length) alert("The signal for " + miss.join(", ") + " reached no waiting batch.");
  } catch (e) { alert(e.message); }
  pollLive(true); loadAuto();
}

// ---------------------------------------------------------------- live
async function pollLive(once) {
  clearTimeout(S.pollT);
  try {
    S.live = await api("/api/live");
    renderLive();
  } catch (e) {
    $("live-state").innerHTML = chip("critical", "engine: " + e.message);
  }
  const m = S.live && S.live.monitor;
  const fast = S.live && (S.live.building || (m && !m.done) || (S.live.gate && S.live.gate.parked));
  if (S.wasBuilding && !fast) { loadHistory(); loadPreflight(false); }
  S.wasBuilding = fast;
  S.pollT = setTimeout(pollLive, fast ? 4000 : 20000);
}
function renderLive() {
  const L = S.live, m = L.monitor;
  const batch = (m && !m.done && m.batch) || L.latest_batch;
  const inBatch = L.aggregates.filter((a) => a.batch === batch);
  let st;
  const G = L.gate && !L.gate.error && L.gate.batch === batch ? L.gate : null;
  if (G && G.parked) st = chip("info", `waiting for data: ${G.pending.length} of ${G.gated.length} gated dataset(s)`) + ` <span class="muted small">batch ${short(batch)}</span>`;
  else if (L.building) st = chip("busy", `building: ${L.busy.length} aggregate(s) in progress`) + ` <span class="muted small">batch ${short(batch)}</span>`;
  else st = chip("good", "idle") + ` <span class="muted small">latest batch ${short(batch)}</span>`;
  if (m) st += ` <span class="small">· console run ${esc(m.outcome)}${m.elapsed_s != null ? ", " + fmtS(m.wall_s || m.elapsed_s) : ""}</span>`;
  st += ` <span class="muted small">· polled ${fmtT(L.server_utc, false)}</span>`;
  $("live-state").innerHTML = st;
  renderGate(G, L.gate && L.gate.error, L.ready_calls);
  gantt($("live-gantt"), inBatch, { title: "Aggregates of batch " + short(batch), sub: "One bar per aggregate, from the engine's materialization start and end.", empty: "No aggregate in this batch has started yet." });
  $("live-table").innerHTML = table([
    { h: "Aggregate", f: (a) => esc(a.label) },
    { h: "Status", f: (a) => statusChip(a.status) },
    { h: "Batch", f: (a) => `<span class="mono">${short(a.batch)}</span>` },
    { h: "Start", f: (a) => fmtT(a.start, false) },
    { h: "Duration", num: true, f: (a) => (a.start ? fmtS(((a.end ? Date.parse(a.end) : Date.now()) - Date.parse(a.start)) / 1000) : "–") },
    { h: "Average", num: true, f: (a) => (a.avg_build_ms ? fmtS(a.avg_build_ms / 1000) : "–") },
    { h: "Rows", num: true, f: (a) => fmtN(a.rows) },
    { h: "Incremental", f: (a) => (a.incremental ? "yes" : a.incremental === false ? chip("warning", "no") : "–") },
  ], L.aggregates);
}

// ---------------------------------------------------------------- history
async function loadHistory() {
  try {
    S.hist = await api("/api/history");
  } catch (e) {
    $("hist-note").innerHTML = `<span class="err">${esc(e.message)}</span>`;
    return;
  }
  renderHistory();
}
function shownRuns() {
  const runs = (S.hist && S.hist.runs) || [];
  return S.showEngine ? runs : runs.filter((r) => r.source !== "engine batch");
}
function runLabel(r) { return r.cycle ? "C" + r.cycle : r.console_no ? "R" + r.console_no : r.auto_no ? "A" + r.auto_no : short(r.batch).slice(0, 4); }
function renderHistory() {
  const h = S.hist, runs = shownRuns();
  const hidden = h.runs.length - runs.length;
  $("hist-note").innerHTML = `${runs.length} run(s) shown${hidden ? `, ${hidden} other engine batch(es) hidden` : ""}. ` +
    `Sources: console and scheduler runs in <span class="mono">${esc(h.runs_dir)}</span>, engine instance history.` +
    "<br>¹ Late lines: lines for business days before yesterday. " +
    "Console runs (R1, R2…) are builds started from this console; their lines are the lines in the rewrite window at the pre-build check, including the 1 h grace. Their sums come from the latest Check sums run after the build." +
    "<br>² Estimated compute: time each warehouse spent executing the build's write statements (overlaps merged) × the warehouse size's credits per hour" +
    ((S.status.cost || {}).price ? ` × ${(S.status.cost.currency || "")} ${S.status.cost.price} per credit` : " (start the console with --credit-price to show money)") +
    ". An estimate, not the bill: Snowflake's billed credits need ACCOUNT_USAGE, which an AtScale service role usually cannot read. Shown only for runs whose statements were fetched with timing (Snowflake keeps 7 days of INFORMATION_SCHEMA query history)." +
    (h.engine_error ? ` <span class="err">Engine history unavailable: ${esc(h.engine_error)}</span>` : "");
  const sel = S.sel;
  const cr = S.histN ? runs.slice(-S.histN) : runs, of = cr.length < runs.length ? ` · last ${cr.length} of ${runs.length}` : "";
  barChart($("ch-duration"), "Build duration", "Wall time per batch, engine start to last aggregate end" + of, cr, (r) => r.duration_s, runLabel, (v, ax) => (ax ? fmtAxisS(v) : v >= 120 ? Math.round(v / 60) + " min" : fmtS(v)), sel, TIME_STEPS);
  barChart($("ch-days"), "Business days rewritten", "From the oldest business day loaded since the watermark" + of, cr, (r) => r.days_rewritten, runLabel, (v) => String(Math.round(v)), sel);
  barChart($("ch-gb"), "GB read by the build", "Sum over write statements (Snowflake query history)" + of, cr, (r) => (r.statements || {}).gb, runLabel, (v) => fmtGB(v), sel);
  const tipHtml = (key) => {
    const r = runs.find((x) => (x.batch || x.evidence) === key);
    if (!r) return "";
    return `<b>${esc(r.source)}</b> · batch ${short(r.batch)}<br>${fmtT(r.start)}<br>duration ${fmtS(r.duration_s)}<br>` +
      `days rewritten ${r.days_rewritten ?? "–"}<br>read ${fmtGB((r.statements || {}).gb)}<br>` +
      (r.alerts.length ? r.alerts.map((a) => esc(a.text)).join("<br>") : "no alerts") + "<br><i>click for detail</i>";
  };
  ["ch-duration", "ch-days", "ch-gb"].forEach((id) => bindTips($(id), tipHtml, (k) => selectRun(k)));
  const sumsCell = (r) => (r.sums.pass === true ? chip("good", "exact") : r.sums.pass === false ? chip("critical", "differs") : chip("neutral", "not checked")) +
    (r.sums.source === "console check" ? `<span class="muted small"> ${fmtT(r.sums.checked_utc, false)}</span>` : "");
  const slowest = (r) => { const q = (r.queries || []).filter((x) => x.seconds != null); return q.length ? fmtS(Math.max(...q.map((x) => x.seconds))) : "–"; };
  $("hist-table").innerHTML = table([
    { h: "Run", f: (r) => `<b>${esc(r.source)}</b>` },
    { h: "Batch", f: (r) => `<span class="mono">${short(r.batch)}</span>` },
    { h: "Start", f: (r) => fmtT(r.start) },
    { h: "Duration", num: true, f: (r) => fmtS(r.duration_s) },
    { h: "Rewrote from", f: (r) => esc((r.statements || {}).from_day || r.expect_from || "–") },
    { h: "Days", num: true, f: (r) => fmtN(r.days_rewritten) },
    { h: "Lines loaded", num: true, f: (r) => fmtN(r.lines_loaded) },
    { h: "Late lines ¹", num: true, f: (r) => fmtN(r.late_lines) },
    { h: "Statements", num: true, f: (r) => fmtN((r.statements || {}).n) },
    { h: "GB read", num: true, f: (r) => fmtGB((r.statements || {}).gb) },
    { h: "Spill", num: true, hideEmpty: true, f: (r) => { const s = r.statements || {}; return s.spill_matched ? fmtGB((s.spill_local_gb || 0) + (s.spill_remote_gb || 0)) : "–"; } },
    { h: "Warehouses", f: whCell },
    { h: "Est. compute ²", num: true, f: (r) => fmtCost((r.statements || {}).estimate) },
    { h: "Sums", f: sumsCell },
    { h: "Slowest query", num: true, hideEmpty: true, f: slowest },
    { h: "Alerts", wrap: true, f: (r) => r.alerts.map((a) => chip(a.level, a.text)).join("") || chip("good", "none") },
  ], runs, { click: true, rowClass: (r) => ((r.batch || r.evidence) === S.sel ? "sel" : "") });
  $("hist-table").querySelectorAll("tr.click").forEach((tr) => tr.addEventListener("click", () => { const r = runs[+tr.dataset.i]; selectRun(r.batch || r.evidence); }));
  if (S.sel) renderDetail();
}
function selectRun(key) { S.sel = key; renderHistory(); $("detail").scrollIntoView({ behavior: "smooth", block: "nearest" }); }
function renderDetail() {
  const r = ((S.hist && S.hist.runs) || []).find((x) => (x.batch || x.evidence) === S.sel);
  const el = $("detail");
  if (!r) { el.innerHTML = ""; return; }
  const s = r.statements || {}, e = r.engine || {};
  const canStm = S.status.snowflake && r.batch && !s.estimate;
  const est = s.estimate;
  let html = `<div class="sec-head"><h3>${esc(r.source)} · batch <span class="mono">${esc(r.batch || "–")}</span></h3>
    <div class="actions">${canStm ? `<button id="btn-stm">${s.list && s.list.length ? "Refetch statements with timing" : "Fetch statements from Snowflake"}</button>` : ""}<button id="btn-close" class="link">close</button></div></div>
    <div class="kv">
      <div>Start</div><div>${fmtT(r.start)}</div>
      <div>Duration</div><div>${fmtS(r.duration_s)}${r.wall_s && e.engine_wall_s ? ` (engine ${fmtS(e.engine_wall_s)}; trigger-to-done ${fmtS(r.wall_s)})` : ""}</div>
      <div>Load the build saw</div><div>${esc(r.latest_load || "–")}</div>
      <div>${r.lines_from_window ? "Lines in the rewrite window" : "Lines loaded since previous build"}</div><div>${fmtN(r.lines_loaded)} (${fmtN(r.late_lines)} for business days before yesterday${r.lines_from_window ? "; counted at the pre-build check, including the 1 h grace" : "; oldest " + esc(r.oldest_loaded_day || "–")})</div>
      <div>Expected rewrite from</div><div>${esc(r.expect_from || "–")} · actual from DELETE statements ${esc(s.from_day || "–")} · ${fmtN(r.days_rewritten)} day(s)</div>
      <div>Write statements</div><div>${fmtN(s.n)} · ${fmtS(s.secs)} summed · ${fmtGB(s.gb)} read · ${fmtN(s.rows)} rows inserted${s.spill_matched ? ` · spill ${fmtGB(s.spill_local_gb)} local, ${fmtGB(s.spill_remote_gb)} remote (${s.spill_matched} statements matched)` : ""}</div>
      ${s.exec_s != null ? `<div>Statement time</div><div>${fmtS(s.exec_s)} executing · ${fmtS(s.compile_s)} compiling · ${fmtS(s.queued_s)} queued · ${fmtS(s.blocked_s)} waiting on locks · ${fmtS(s.retry_s)} retried (summed over statements)${(s.failed_statements || []).length ? " · " + chip("critical", s.failed_statements.length + " failed") : ""}</div>` : ""}
      ${est ? `<div>Estimated compute ²</div><div><b>${fmtCost(est)}</b> while executing · up to ${fmtCr(est.credits_if_resumed)} cr${est.cost_if_resumed != null ? " (" + (est.currency ? est.currency + " " : "") + est.cost_if_resumed.toFixed(2) + ")" : ""} if the build resumed a suspended warehouse (60 s minimum)<br>
        ${Object.entries(est.warehouses).map(([w, x]) => `<span class="mono">${esc(w)}</span> ${esc(x.size || "?")}, ${x.credits_per_hour ?? "?"} cr/h, busy ${fmtS(x.busy_s)} → ${fmtCr(x.credits)} cr`).join("<br>")}<br>
        <span class="muted small">Cloud services ${fmtCr(est.cloud_services_credits)} cr (billed only above 10% of the day's compute). Not the bill: no idle time before auto-suspend, and other work on the same warehouse is not split out.</span></div>` : ""}
      <div>Sums</div><div>${r.sums.pass === true ? chip("good", "exact") : r.sums.pass === false ? chip("critical", "differs") : chip("neutral", "not checked")}
        ${Object.entries(r.sums.checks || {}).map(([k, v]) => chip(v === "PASS" ? "good" : "critical", k)).join("")}
        ${r.sums.group_cells != null ? chip(r.sums.group_mismatches ? "critical" : "good", `group check ${r.sums.group_mismatches}/${r.sums.group_cells} cells differ`) : ""}</div>
      <div>Sums source</div><div>${r.sums.source === "console check" ? `Check sums at ${fmtT(r.sums.checked_utc)}, business days from ${esc(r.sums.since_day)} (<span class="mono">${esc(r.sums.file)}</span>)` : r.sums.pass == null ? "not checked: use Check sums below" : "scheduler sums check"}</div>
      <div>Evidence</div><div class="mono">${esc([r.evidence, r.console_run].filter(Boolean).join(", ") || "engine only")}</div>
      <div>Alerts</div><div>${r.alerts.map((a) => chip(a.level, a.text)).join("") || chip("good", "none")}</div>
    </div>
    <div id="det-gantt" class="chart"></div>`;
  if (s.list && s.list.length) {
    html += `<h3>Write statements (${s.list.length})</h3>` + table([
      { h: "Start", f: (x) => esc(x.st) }, { h: "Type", f: (x) => esc(x.type) }, { h: "Aggregate table", f: (x) => `<span class="mono">${esc(x.agg)}</span>` },
      { h: "Seconds", num: true, f: (x) => fmtN(x.secs) }, { h: "Executing", num: true, f: (x) => (x.exec_s == null ? "–" : x.exec_s + " s") },
      { h: "Queued", num: true, f: (x) => (x.queued_s == null ? "–" : x.queued_s + " s") }, { h: "Warehouse", f: (x) => esc(x.wh_size || x.wh || "–") },
      { h: "Status", f: (x) => (x.status && x.status !== "SUCCESS" ? chip("critical", x.status) : esc(x.status || "–")) },
      { h: "GB", num: true, f: (x) => fmtGB(x.gb) }, { h: "Rows", num: true, f: (x) => fmtN(x.rows) },
      { h: "Business days in the statement", f: (x) => esc((x.days || "none").slice(0, 60)) }], s.list);
  }
  if ((r.queries || []).length) {
    html += `<h3>Query shapes after the build</h3>` + table([
      { h: "Query", f: (q) => esc(q.query) }, { h: "Seconds", num: true, f: (q) => (q.error ? chip("critical", "failed") : fmtN(q.seconds)) },
      { h: "Rows", num: true, f: (q) => fmtN(q.rows) }, { h: "Read base table", f: (q) => (q.raw ? chip("warning", "yes") : q.raw === false ? "no" : "–") }], r.queries);
  }
  if ((r.sums.lines || []).length) html += `<h3>Sums check output</h3><pre class="lines">${esc(r.sums.lines.join("\n"))}</pre>`;
  const later = (r.later_checks || []).filter((c) => c.file !== r.sums.file);
  if (later.length) html += `<h3>Other sums checks after this build</h3>` + table([
    { h: "Checked", f: (c) => fmtT(c.checked_utc) }, { h: "Business days from", f: (c) => esc(c.since_day) },
    { h: "Result", f: (c) => (c.pass ? chip("good", "exact") : chip("critical", "differs")) }, { h: "File", f: (c) => `<span class="mono">${esc(c.file)}</span>` }], later);
  el.innerHTML = html;
  gantt($("det-gantt"), e.aggregates || [], { title: "Aggregate timeline", sub: "From the engine's instance history.", empty: "The engine has no instance timings for this batch." });
  $("btn-close").addEventListener("click", () => { S.sel = null; renderHistory(); });
  if (canStm) $("btn-stm").addEventListener("click", async () => {
    try { await api("/api/statements", { batch: r.batch }); loadJobs(); } catch (err) { alert(err.message); }
  });
}
$("chk-engine").addEventListener("change", (e) => { S.showEngine = e.target.checked; renderHistory(); });
$("hist-n").value = String(S.histN);
$("hist-n").addEventListener("change", (e) => { S.histN = +e.target.value; localStorage.setItem("histN", S.histN); renderHistory(); });
$("btn-reload").addEventListener("click", loadHistory);

// ---------------------------------------------------------------- jobs
async function loadJobs() {
  let jobs = [];
  try { jobs = await api("/api/jobs"); } catch (e) { /* shown elsewhere */ }
  const canSums = S.status && S.status.target !== "mock" && S.status.sums_configured;
  $("jobs").innerHTML = `<div class="actions" style="margin:6px 0 8px">
      ${canSums ? `<button id="btn-sums">Check sums against the raw table (last 3 business days)</button>` : `<span class="muted small">Sums check needs a real engine and sums_check.command in the config.</span>`}
    </div>` + table([
    { h: "Job", f: (j) => esc(j.kind) }, { h: "Started", f: (j) => fmtT(j.started_utc) },
    { h: "Status", f: (j) => (j.status === "done" ? chip("good", "done") : j.status === "error" ? chip("critical", "error") : chip("busy", "running")) },
    { h: "Result", f: (j) => (j.error ? `<span class="err">${esc(j.error)}</span>` : j.result ? `<pre class="lines">${esc(j.result.lines ? j.result.lines.join("\n") : JSON.stringify(j.result))}</pre>` : "") },
  ], jobs);
  const b = $("btn-sums");
  if (b) b.addEventListener("click", async () => {
    b.disabled = true;
    try { await api("/api/sums", {}); } catch (err) { alert(err.message); }
    loadJobs();
  });
  if (jobs.some((j) => j.status === "running")) setTimeout(loadJobs, 5000);
  else if (S.jobsWereRunning) loadHistory();
  S.jobsWereRunning = jobs.some((j) => j.status === "running");
}

// ---------------------------------------------------------------- automatic refresh (autorefresh.py, a separate process)
S.auto = null; S.loads = null; S.autoHours = 24;
async function loadAuto() {
  try { S.auto = await api("/api/auto?hours=" + S.autoHours); } catch (e) { S.auto = { error: e.message }; }
  if (S.status && (!S.loads || S.loads.hours !== S.autoHours || Date.now() - (S.loadsT || 0) > 300000)) {
    try { S.loads = await api("/api/loads?hours=" + S.autoHours); S.loadsT = Date.now(); } catch (e) { S.loads = { loads: [], error: e.message, hours: S.autoHours }; S.loadsT = Date.now(); }
  }
  renderAuto();
}
function renderAuto() {
  const a = S.auto || {}, st = a.state || {}, c = a.controls || {};
  const running = a.alive === true || (a.alive == null && a.heartbeat_age_s != null && a.heartbeat_age_s < 600);
  const lastB = st.last_build || {}, ld = st.last_load || {}, held = st.held, dec = st.last_decision || {};
  const hbOld = a.heartbeat_age_s != null && a.heartbeat_age_s > 600;
  $("auto-why").innerHTML = a.error ? `<span class="err">${esc(a.error)}</span>` : !a.state
    ? 'The scheduler has not run on this target yet. Start it with <span class="mono">autorefresh.py</span> (watch only) or <span class="mono">autorefresh.py --arm</span>; see the README.'
    : [running ? chip("good", "running") : chip("critical", "not running"),
       st.armed ? chip("warning", "armed: triggers builds") : chip("neutral", "watch only"),
       c.PAUSE ? chip("warning", "paused") : "", held ? chip("warning", "build held") : "",
       st.alert ? chip(st.alert.level, st.alert.text) : "",
       `phase <b>${esc(st.phase || "–")}</b> since ${fmtT(st.phase_since_utc, false)}`,
       hbOld ? `<span class="err">last heartbeat ${fmtS(a.heartbeat_age_s)} ago</span>` : `heartbeat ${fmtS(a.heartbeat_age_s)} ago`,
       st.pause_reason ? `pause: ${esc(st.pause_reason)}` : ""].filter(Boolean).join(" · ");
  const tile = (k, v, s) => `<div class="tile"><div class="k">${esc(k)}</div><div class="v">${v}</div><div class="s">${s || ""}</div></div>`;
  const wmStamp = (st.watermark || {}).value;
  const fresh = lastB.finished_utc ? (Date.now() - Date.parse(lastB.finished_utc)) / 1000 : null;
  renderStatusLine(a, st, c, running, hbOld, lastB, wmStamp, fresh);
  $("auto-tiles").innerHTML = !a.state ? "" :
    tile("Next expected load", st.next_expected_utc ? fmtT(st.next_expected_utc, false) : "–", esc(st.schedule_how || "")) +
    tile("Last load seen", ld.stamp ? esc(ld.stamp.slice(11, 19)) : "–", ld.commit_seen_utc ? `commit seen ${fmtT(ld.commit_seen_utc, false)} · ${fmtN(ld.lines)} lines${ld.late ? " · late" : ""}${ld.catch_up ? " · catch-up after sleep" : ""}` : "") +
    tile("Last decision", dec.action ? esc(dec.action) : "–", dec.reason ? esc(dec.reason) + (dec.window ? ` · window ${dec.window.days} d from ${esc(dec.window.from)}` : "") : "") +
    tile("Last automatic build", lastB.auto_no ? "A" + lastB.auto_no + " " + esc(lastB.outcome || "") : "–",
      lastB.auto_no ? `${fmtT(lastB.triggered_utc, false)} · ${fmtS(lastB.wall_s)} · load to fresh ${fmtS(lastB.load_to_fresh_s)} · sums ${esc(lastB.sums_result || "–")}` : "none yet");
  const late = st.late;
  $("late-box").hidden = !(late && running);
  if (late) {
    $("late-text").innerHTML = `<b>${esc(late.text)}.</b> Keep waiting: the batch builds when it arrives, or on its own at ${fmtHM(late.deadline_utc)}. Build what is ready: mark ${esc(late.pending.join(", "))} ready now; the batch builds with the data that is there and goes live.`;
    $("btn-late-build").dataset.batch = late.batch;
    $("btn-late-wait").disabled = !!c.KEEP_WAITING;
  }
  $("btn-auto-approve").disabled = !held || !!c.APPROVE;
  $("btn-auto-approve").hidden = !held;
  $("btn-auto-approve").title = held ? held.reason : "no build is held";
  $("btn-auto-pause").disabled = !!c.PAUSE;
  $("btn-auto-resume").disabled = !c.PAUSE;
  $("btn-auto-resume").className = "seg-btn run" + (c.PAUSE ? "" : " on");
  $("btn-auto-pause").className = "seg-btn pause" + (c.PAUSE ? " on" : "");
  $("btn-auto-resume").setAttribute("aria-pressed", String(!c.PAUSE));
  $("btn-auto-pause").setAttribute("aria-pressed", String(!!c.PAUSE));
  autoTimeline();
  const allCyc = (a.cycles || []).slice().reverse().slice(0, 60);
  const cyc = S.cyclesAll ? allCyc : allCyc.slice(0, 8);
  $("btn-cycles-all").textContent = S.cyclesAll ? "Show latest 8" : `Show all ${allCyc.length}`;
  $("btn-cycles-all").hidden = allCyc.length <= 8;
  const actChip = (x) => x.event === "decision"
    ? chip(x.action === "build" ? "good" : x.action === "hold" ? "warning" : x.action === "would build" ? "info" : "neutral", x.action)
    : x.event === "build" ? chip(String(x.outcome).startsWith("finished on timeout") ? "warning" : x.outcome === "finished" ? "good" : "critical", "build " + (x.outcome || ""))
    : x.event === "late" ? chip("warning", "late: " + (x.pending || []).join(", "))
    : x.event === "gate_failure" ? chip("critical", "failed while waiting: " + (x.failed || []).join(", "))
    : chip(x.event === "gap" || x.event === "no_load" ? "warning" : "neutral", x.event);
  const detail = (x) => x.reason || (x.event === "build" ? `A${x.auto_no} batch ${short(x.batch)} · ${fmtS(x.wall_s)} · load to fresh ${fmtS(x.load_to_fresh_s)} · sums ${x.sums || "–"}`
    : x.event === "gap" ? `laptop slept or process suspended for ${fmtS(x.seconds)} (${x.during})`
    : x.event === "no_load" ? `nothing committed after ${fmtT(x.expected_utc, false)}` : "");
  $("auto-cycles").innerHTML = table([
    { h: "Time", f: (x) => fmtT(x.t) },
    { h: "What", f: actChip },
    { h: "Detail", wrap: true, f: (x) => esc(detail(x)) + ((x.warnings || []).length ? " " + x.warnings.map((w) => chip("warning", w)).join("") : "") },
    { h: "Window", f: (x) => (x.window ? `${x.window.days} d · ${fmtN(x.window.lines)} lines` : "–") },
    { h: "Load", f: (x) => esc(x.load || x.latest_load || "–") },
  ], cyc, { rowClass: (x) => (x.event === "build" && x.outcome !== "finished" ? "bad" : "") });
}
// The status line: one sentence that answers "are the aggregates fresh and is the refresh healthy?"
function renderStatusLine(a, st, c, running, hbOld, lastB, wmStamp, fresh) {
  const ICON = { good: "✓", warning: "!", critical: "✕", busy: "<span>◔</span>", neutral: "–" };
  let lvl, main;
  const sub = [];
  const phase = (st.phase || "").toLowerCase();
  const nextLoad = st.next_expected_utc ? `Next load expected ${fmtHM(st.next_expected_utc)}.` : "";
  const wmMs = wmStamp ? parseLoadTs(wmStamp) : NaN;
  const upTo = wmStamp ? `Aggregates hold loads up to ${isNaN(wmMs) ? esc(String(wmStamp).slice(11, 16)) : fmtHM(new Date(wmMs).toISOString())}` : "";
  if (a.error) { lvl = "critical"; main = "The console cannot read the scheduler."; sub.push(esc(a.error)); }
  else if (!a.state) { lvl = "neutral"; main = "The automatic refresh has not run on this target yet."; }
  else if (!running) { lvl = "critical"; main = "The automatic refresh is not running."; sub.push(`Last heartbeat ${fmtS(a.heartbeat_age_s)} ago.`); }
  else if (st.alert && st.alert.level === "critical") { lvl = "critical"; main = esc(st.alert.text); }
  else if (st.late) { lvl = "warning"; main = esc(st.late.text) + "."; sub.push("Choose below: keep waiting, or build what is ready."); }
  else if (/^waiting for data/.test(phase)) { lvl = "busy"; main = `Gated batch waiting for data since ${fmtHM(st.phase_since_utc)}${st.gate && st.gate.batch === st.batch && (st.gate.pending || []).length ? ": " + esc(st.gate.pending.join(", ")) + " not ready yet" : ""}.`; }
  else if (/build|watch|verif/.test(phase)) { lvl = "busy"; main = `Building now, since ${fmtHM(st.phase_since_utc)}${phase === "building" ? "" : " (" + esc(st.phase) + ")"}.`; }
  else if (st.held) { lvl = "warning"; main = "A build is held and waits for your approval."; sub.push(esc(st.held.reason || "")); }
  else if (c.PAUSE) { lvl = "warning"; main = "Automatic refresh is paused."; if (st.pause_reason) sub.push("Reason: " + esc(st.pause_reason) + "."); }
  else if (st.alert) { lvl = "warning"; main = esc(st.alert.text); }
  else if (lastB.outcome && !String(lastB.outcome).startsWith("finished")) { lvl = "warning"; main = `Last automatic build ${esc(lastB.outcome)}.`; }
  else {
    lvl = "good";
    main = (upTo ? upTo + "." : "Up to date.") + (lastB.load_to_fresh_s != null ? ` Fresh ${fmtS(lastB.load_to_fresh_s)} after the load.` : "");
  }
  if (lvl !== "good" && upTo) sub.push(upTo + (fresh != null ? `, built ${fmtS(fresh)} ago.` : "."));
  else if (fresh != null) sub.push(`Last automatic build finished ${fmtS(fresh)} ago.`);
  if (nextLoad) sub.push(nextLoad);
  if (a.state) sub.push(st.armed ? "Armed: builds start on their own." : "Watch only: builds need the console.");
  const el = $("status-line");
  el.className = "status-line " + lvl;
  el.querySelector(".sl-icon").innerHTML = ICON[lvl];
  el.querySelector(".sl-main").innerHTML = main;
  el.querySelector(".sl-sub").innerHTML = sub.filter(Boolean).join(" ");
  document.title = ({ good: "✓ ", warning: "! ", critical: "✕ ", busy: "◔ " }[lvl] || "") + (S.status && S.status.catalog_name ? S.status.catalog_name + " " : "") + "build console";
}
function parseLoadTs(s) { return Date.parse(String(s).replace(" ", "T").replace(/ ([+-]\d\d)(\d\d)$/, "$1:$2")); }
function autoTimeline() {
  const el = $("auto-timeline");
  const hours = S.autoHours, t1 = Date.now(), t0 = t1 - hours * 3600e3;
  const loads = ((S.loads || {}).loads || []).map((l) => ({ t: parseLoadTs(l.ts), n: l.n, late: l.late, ts: l.ts })).filter((l) => l.t >= t0);
  const seen = ((S.auto || {}).loads || []).map((l) => ({ t: Date.parse(l.commit_seen_utc), l })).filter((s) => s.t >= t0);
  const runs = ((S.hist && S.hist.runs) || []).filter((r) => r.source !== "engine batch" && r.start && Date.parse(r.start) >= t0);
  const W = Math.max(1500, Math.round((1500 * hours) / 24)), L = 70, R = 10, H = 172, laneL = 20, laneLh = 70, laneB = 116, laneBh = 18, laneD = 148;
  const x = (t) => L + ((W - L - R) * (t - t0)) / (t1 - t0);
  let g = "";
  const stepH = 1;   // the chart widens with the window (24 h per screen), so every hour keeps its label
  const first = new Date(t0); first.setUTCMinutes(0, 0, 0);
  for (let t = first.getTime() + 3600e3; t <= t1; t += 3600e3) {
    const bo = tzParts(new Date(t)), h = +bo.hour;
    if (h % stepH) continue;
    g += `<line class="grid" x1="${x(t)}" x2="${x(t)}" y1="${laneL - 6}" y2="${laneD + 6}"/><text x="${x(t)}" y="${H - 2}" text-anchor="middle">${bo.hour}:00${h === 0 ? " " + bo.day + "." + bo.month + "." : ""}</text>`;
  }
  g += `<text x="${L - 6}" y="${laneL + laneLh / 2}" text-anchor="end">loads</text><text x="${L - 6}" y="${laneB + 13}" text-anchor="end">builds</text><text x="${L - 6}" y="${laneD + 4}" text-anchor="end">seen</text>`;
  const lg = (n) => Math.log10(Math.max(1, n));
  const maxL = Math.max(6, ...loads.map((l) => lg(l.n)));
  g += `<line class="axis" x1="${L}" x2="${W - R}" y1="${laneL + laneLh}" y2="${laneL + laneLh}"/>`;
  loads.forEach((l, i) => {
    const h = Math.max(1.5, (laneLh * lg(l.n)) / maxL);
    g += `<rect class="ldbar${l.late ? " fail" : ""}" x="${x(l.t) - 3}" y="${laneL + laneLh - h}" width="6" height="${h}" rx="2"/>` +
      `<rect class="hit" data-tip="L${i}" x="${x(l.t) - 4}" y="${laneL}" width="8" height="${laneLh}"/>`;
  });
  runs.forEach((r, i) => {
    const s = Date.parse(r.start), e = s + 1000 * (r.duration_s || 30);
    const bx = x(s), bw = Math.max(3, x(e) - bx), bad = r.alerts.some((a) => a.level === "critical");
    g += `<rect class="bar${bad ? " fail" : ""}" x="${bx}" y="${laneB}" width="${bw}" height="${laneBh}" rx="2"/>` +
      `<text class="val" x="${bx}" y="${laneB - 3}">${esc(runLabel(r))}</text><rect class="hit" data-tip="R${i}" x="${bx - 3}" y="${laneB - 12}" width="${bw + 6}" height="${laneBh + 12}"/>`;
  });
  seen.forEach((s, i) => { g += `<circle class="dot" cx="${x(s.t)}" cy="${laneD}" r="3"/><rect class="hit" data-tip="S${i}" x="${x(s.t) - 4}" y="${laneD - 6}" width="8" height="12"/>`; });
  scrollSvg(el, `<div class="csub">Last ${hours} hours, ${esc(TZ)} time${hours > 24 ? ". Scroll sideways for earlier hours" : ""}. Bar height is the load's line count on a log scale${S.loads && S.loads.error ? ". Load history failed: " + esc(S.loads.error) : S.loads && S.loads.source ? ", from the scheduler log" : ""}. Builds are labelled A (automatic), R (console) or C (cycle); pink marks a critical alert.</div>`, `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="loads and builds timeline">${g}</svg>`, (100 * hours) / 24);
  bindTips(el, (k) => {
    const i = +k.slice(1);
    if (k[0] === "L") { const l = loads[i]; return `<b>load ${esc(l.ts)}</b><br>${fmtN(l.n)} lines${l.late ? `<br>${fmtN(l.late)} late lines` : ""}`; }
    if (k[0] === "R") { const r = runs[i]; return `<b>${esc(r.source)}</b> · ${short(r.batch)}<br>${fmtT(r.start)} · ${fmtS(r.duration_s)}<br>${r.alerts.map((a) => esc(a.text)).join("<br>") || "no alerts"}<br><i>click for detail</i>`; }
    const s = seen[i].l; return `<b>commit seen ${fmtT(s.commit_seen_utc, false)}</b><br>stamp ${esc(s.stamp)}<br>${fmtN(s.lines)} lines`;
  }, (k) => { if (k[0] === "R") { const r = runs[+k.slice(1)]; selectRun(r.batch || r.evidence); } });
}
async function autoControl(action) {
  if (action === "approve" && !confirm("Let the scheduler build the held window now? It builds only if it was started with --arm.")) return;
  try { await api("/api/auto/control", { action }); } catch (e) { alert(e.message); }
  loadAuto();
}
$("btn-auto-pause").addEventListener("click", () => autoControl("pause"));
$("btn-auto-resume").addEventListener("click", () => autoControl("resume"));
$("btn-auto-approve").addEventListener("click", () => autoControl("approve"));
$("btn-late-wait").addEventListener("click", () => autoControl("keep_waiting"));
$("btn-late-build").addEventListener("click", (e) => gateSignal({ all: true }, e.currentTarget.dataset.batch));
$("btn-cycles-all").addEventListener("click", () => { S.cyclesAll = !S.cyclesAll; renderAuto(); });
$("auto-hours").addEventListener("change", (e) => { S.autoHours = +e.target.value; loadAuto(); });
setInterval(loadAuto, 15000);

// ---------------------------------------------------------------- warehouses
const WH_SHORT = { "X-Small": "XS", Small: "S", Medium: "M", Large: "L", "X-Large": "XL", "2X-Large": "2XL", "3X-Large": "3XL", "4X-Large": "4XL" };
const whShort = (w, size) => WH_SHORT[size] || (String(w || "?").match(/_(X*S|M|X*L|\dXL)$/) || [])[1] || String(w || "?");
async function loadWarehouses() {
  try { S.wh = await api("/api/warehouses?hours=" + (S.whHours || 24)); } catch (e) { S.wh = { error: e.message }; }
  renderWarehouses();
  if (S.hist) renderHistory();
}
function renderWarehouses() {
  const w = S.wh || {};
  if (w.error) { $("wh-why").innerHTML = `<span class="err">${esc(w.error)}</span>`; return; }
  const usage = w.usage || [], runs = w.runs || [], off = runs.filter((r) => r.off_mapping);
  const tot = usage.reduce((a, u) => a + (u.credits || 0), 0), totR = usage.reduce((a, u) => a + (u.credits_if_resumed || 0), 0);
  const ins = usage.find((u) => (u.types || {}).INSERT), del = usage.find((u) => (u.types || {}).DELETE);
  $("wh-why").innerHTML = w.mapping_error ? `<span class="err">Mapping not readable: ${esc(w.mapping_error)}</span>` :
    off.length ? chip("warning", `Aggregate build mapping changed`) +
      ` It now points to ${esc(whShort(w.aggregate_build_warehouse))}, but ${off.length} of ${runs.length} builds in this period ran their INSERTs on ` +
      `${esc([...new Set(off.flatMap((r) => r.insert_warehouses))].map((x) => whShort(x)).join(", "))}. The next build shows the new warehouse; compare its time and credits below.` :
    `Statements of each build, by warehouse, against AtScale's query mapping.`;
  const tile = (k, v, s) => `<div class="tile"><div class="k">${esc(k)}</div><div class="v">${v}</div><div class="s">${s || ""}</div></div>`;
  $("wh-tiles").innerHTML =
    tile("Aggregate build warehouse now", esc(whShort(w.aggregate_build_warehouse, ins && ins.warehouse === w.aggregate_build_warehouse ? ins.size : null)), esc(w.aggregate_build_warehouse || "not mapped")) +
    tile(`Builds, last ${w.hours} h`, fmtN(runs.length), "with statement detail") +
    tile("INSERTs ran on", ins ? esc(whShort(ins.warehouse, ins.size)) + " · " + fmtS(ins.busy_s) : "–", ins ? `${fmtN(ins.types.INSERT)} statements, ${fmtGB(ins.gb)} read` : "") +
    tile("DELETEs ran on", del ? esc(whShort(del.warehouse, del.size)) + " · " + fmtS(del.busy_s) : "–", del ? `${fmtN(del.types.DELETE)} statements` : "") +
    tile("Est. compute", fmtCr(tot) + " cr", `${fmtCr(totR)} cr if every build woke the warehouses`);
  $("wh-mapping").innerHTML = table([
    { h: "Query type", f: (m) => (m.role ? esc(m.query_type) : `<span class="muted">${esc(m.query_type)}</span>`) },
    { h: "Connection", f: (m) => `<span class="mono">${esc(m.connection)}</span>` },
    { h: "Snowflake warehouse", f: (m) => `<span class="mono">${esc(m.warehouse)}</span>` },
    { h: "Used by builds", f: (m) => { const u = usage.find((x) => x.warehouse === m.warehouse); return u ? chip("good", Object.keys(u.types).join(", ")) : "–"; } }], w.mapping || []);
  $("wh-usage").innerHTML = table([
    { h: "Warehouse", f: (u) => `<b>${esc(whShort(u.warehouse, u.size))}</b> <span class="mono muted small">${esc(u.warehouse)}</span>` },
    { h: "Mapped as", f: (u) => esc((u.mapped_as || []).join(", ") || "not mapped") },
    { h: "Builds", num: true, f: (u) => fmtN(u.builds) },
    { h: "Statements", f: (u) => esc(Object.entries(u.types || {}).map(([k, v]) => `${v} ${k}`).join(", ")) },
    { h: "Busy", num: true, f: (u) => fmtS(u.busy_s) },
    { h: "Per build", num: true, f: (u) => (u.builds ? fmtS(u.busy_s / u.builds) : "–") },
    { h: "GB read", num: true, f: (u) => fmtGB(u.gb) },
    { h: "Max queued", num: true, f: (u) => (u.max_queued_s ? u.max_queued_s + " s" : "0") },
    { h: "Est. credits", num: true, f: (u) => fmtCr(u.credits) },
    { h: "If resumed", num: true, f: (u) => fmtCr(u.credits_if_resumed) }], usage);
}
function whCell(r) {
  const x = ((S.wh || {}).runs || []).find((y) => y.batch && y.batch === r.batch);
  if (!x) return "–";
  const parts = Object.entries(x.warehouses).sort((a, b) => (b[1].busy_s || 0) - (a[1].busy_s || 0))
    .map(([w, p]) => `${whShort(w, p.size)} ${fmtS(p.busy_s ?? p.exec_s)}`);
  return esc(parts.join(" · ")) + (x.off_mapping ? " " + chip("warning", "off mapping") : "");
}
$("wh-hours").addEventListener("change", (e) => { S.whHours = +e.target.value; loadWarehouses(); });
setInterval(loadWarehouses, 60000);

// ---------------------------------------------------------------- section tabs
(function tabs() {
  const links = [...document.querySelectorAll(".tabs .tab")];
  const map = { overview: "overview", auto: "overview", next: "next", live: "live", warehouses: "warehouses", history: "history", "jobs-sec": "jobs-sec" };
  const io = new IntersectionObserver((ents) => {
    const vis = ents.filter((e) => e.isIntersecting).sort((x, y) => x.boundingClientRect.top - y.boundingClientRect.top)[0];
    if (!vis) return;
    const id = map[vis.target.id];
    links.forEach((l) => l.classList.toggle("on", l.getAttribute("href") === "#" + id));
  }, { rootMargin: "-110px 0px -55% 0px" });
  Object.keys(map).forEach((id) => { const el = $(id); if (el) io.observe(el); });
})();

// ---------------------------------------------------------------- start
(async function start() {
  try { await loadStatus(); } catch (e) { $("hdr-meta").innerHTML = `<span class="err">${esc(e.message)}</span>`; }
  const m = location.hash.match(/run=([0-9a-z-]+)/i);   // link straight to a run: #run=<batch id>
  if (m) S.sel = m[1];
  pollLive();
  loadHistory();
  loadPreflight(false);
  loadJobs();
  loadAuto();
  loadWarehouses();
})();

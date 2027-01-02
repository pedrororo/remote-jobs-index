"use strict";

// Data contract: data/v2/meta.json describes the row layout; see
// pipeline/publish/export.py. Rows are positional arrays, "dict" fields index
// into lookups[table], "dict_list" fields hold lists of such indexes.
const DATA = "data/v2/";
const PAGE = 50;
const TECH = "tech";
const ALL = "all";
const DEFAULT_SORT = "best";  // the newest first when there is no search text

const S = {
  meta: null, lk: null, ins: null, cfg: {},
  details: new Map(), // bucket -> Promise<{id: summary}>
  F: {},             // field name -> column index
  cache: new Map(), cachedRows: 0,
  matches: 0, pending: null, tally: null, searchKey: "",
  partial: false,     // true while only latest.json is loaded
  latest: [],         // the rows of latest.json, kept to return to the unfiltered view
  wantAll: false,     // the visitor asked for the full list with no filter set
  filtered: [], shown: 0,
};

const $ = (id) => document.getElementById(id);
const fmt = (n) => Number(n).toLocaleString("en-US");
// Lowercase without accents, so "video" finds "Vídeo" and "sao paulo" finds "São Paulo".
const fold = (text) => String(text).normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();

// Some sources wrap the whole title in quotes.
function cleanTitle(title) {
  const m = /^["“']\s*(.+?)\s*["”']$/.exec(String(title ?? ""));
  return m ? m[1] : title;
}

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
  ));
}

function pretty(key) {
  if (!key) return "";
  const s = String(key).replace(/_/g, " ");
  return s.charAt(0).toUpperCase() + s.slice(1);
}

const label = {
  region: (k) => S.lk.region_labels[k] || pretty(k),
  country: (k) => S.lk.country_names[k] || k,
  role: (k) => S.lk.category_labels[k] || pretty(k),
};

async function getJSON(path) {
  const res = await fetch(DATA + path, { cache: "no-cache" });
  if (!res.ok) throw new Error(`${path}: HTTP ${res.status}`);
  return res.json();
}

// ---------------------------------------------------------------------------
// Loading
// ---------------------------------------------------------------------------
// Keep only a small working set of decoded rows. The browser can reuse the
// versioned responses on disk between searches of the same daily snapshot.
async function loadPart(part, signal) {
  const cached = S.cache.get(part.file);
  if (cached) return cached;
  const version = encodeURIComponent(S.meta.run_id || S.meta.generated_at);
  const res = await fetch(DATA + part.file + "?v=" + version, { cache: "force-cache", signal });
  if (!res.ok) throw new Error(part.file + " HTTP " + res.status);
  const data = await res.json();
  if (data.rows.length !== part.count || (data.run_id && data.run_id !== S.meta.run_id)) {
    throw new Error("The jobs index has changed. Reload for the newest listings.");
  }
  if (signal.aborted) return [];
  while (S.cache.size && S.cachedRows + data.rows.length > 120000) {
    const key = S.cache.keys().next().value;
    S.cachedRows -= S.cache.get(key).length;
    S.cache.delete(key);
  }
  S.cache.set(part.file, data.rows);
  S.cachedRows += data.rows.length;
  return data.rows;
}

// A pages-only rebuild can move fields between the index and cards without
// changing the snapshot. Both file types must share the same layout key.
async function searchFile(part, block, signal) {
  const version = S.meta.run_id || S.meta.generated_at;
  const name = block == null ? part : part + "-" + block;
  const {format, block: blockSize, indexed, card} = S.meta.search;
  const layout = [format, blockSize, indexed.join("."), card.join(".")].join("-");
  const res = await fetch(DATA + "search/" + name + ".json.gz?v=" + encodeURIComponent(version) + "&layout=" + layout,
    {cache: "force-cache", signal});
  if (!res.ok) throw Error("Search file unavailable");
  const bytes = new Uint8Array(await res.arrayBuffer());
  const data = bytes[0] === 31 && bytes[1] === 139
    ? await new Response(new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"))).json()
    : JSON.parse(new TextDecoder().decode(bytes));
  if (data.version !== version || data.part !== part || (block != null && data.block !== block)) {
    throw Error("Search files have changed");
  }
  return data;
}

async function loadCards(rows, signal) {
  const files = new Map();
  await Promise.all(rows.map(async row => {
    const address = row[S.F.id];
    if (!Array.isArray(address)) return;
    const [part, offset] = address, {block, card} = S.meta.search;
    const group = Math.floor(offset / block), key = part + "-" + group;
    if (!files.has(key)) files.set(key, searchFile(part, group, signal));
    const data = await files.get(key);
    const fields = data.cards[offset % block];
    if (fields?.length !== card.length) throw Error("Incomplete job card");
    card.forEach((col, i) => { row[col] = fields[i]; });
  }));
}

let engine, sequence = 0, workerURL, lookups;
function fullLookups() {
  if (Array.isArray(S.lk.company)) return Promise.resolve();
  if (!lookups) {
    lookups = getJSON("lookups.json").then(data => {
      if (data.version && data.version !== (S.meta.run_id || S.meta.generated_at)) {
        throw Error("The jobs index has changed. Reload for the newest listings.");
      }
      S.lk = data;
    })
      .finally(() => { lookups = null; });
  }
  return lookups;
}

function backgroundSearch(st, limit, signal, update, preview) {
  if (!engine) {
    engine = new Worker(workerURL);
    engine.postMessage({init: {meta: S.meta, lk: S.lk, F: S.F}});
  }
  const id = ++sequence;
  return new Promise((resolve, reject) => {
    const cancel = () => {
      engine?.postMessage({cancel: true});
      reject(signal.reason);
    };
    signal.addEventListener("abort", cancel, {once: true});
    engine.onerror = engine.onmessageerror = () => reject(Error("Search worker unavailable"));
    engine.onmessage = ({data}) => {
      if (signal.aborted || data.id !== id) return;
      if (data.error) reject(Error(data.error));
      else if (data.result) resolve(data.result);
      else update(data.percent, data.rows);
    };
    engine.postMessage({id, st, limit, preview});
  });
}

async function runSearch(st, previous, signal, update, preview) {
  // Keep the buffer aligned to pages even when the preview has only a few hits.
  const limit = Math.floor(previous / PAGE) * PAGE + 500;
  await fullLookups();
  if (signal.aborted) return;
  if (workerURL && S.meta.search?.format === 1) {
    try {
      const result = await backgroundSearch(st, limit, signal, update, preview);
      await loadCards(result.rows.slice(0, Math.max(previous, PAGE)), signal);
      return result;
    } catch (err) {
      if (signal.aborted) return;
      console.warn("Using the original job files", err);
      engine?.terminate();
      engine = workerURL = null;
    }
  }
  return searchParts(st, limit, signal, (percent, kept) => {
    const rows = preview && kept.some(g => g.length) ? kept.flat().slice(0, PAGE) : null;
    if (rows) preview = false;
    update(percent, rows);
  });
}

// "data engineer + engenheiro de dados" finds the jobs that match any of the
// searches. A plus right after a word needs a word after it, so "c++" stays whole.
function searches(q) {
  return q.replace(/(\p{L}{2})\+(?=\s*\p{L}{2})/gu, "$1 + ").split(/\s+\+\s*/)
    .map((s) => s.trim()).filter((s) => /[\p{L}\p{N}]/u.test(s));
}

// The words of a search match anywhere, so "data engineer" also finds "Electrical
// Engineer, Data Centers". Levels say which titles fit better, best first: the
// whole phrase, then its opening words, as later ones may be a company ("data
// engineer ibm"). With several searches there is one level: any of the phrases.
function titleLevels(q) {
  const phrases = searches(q).map((s) => words(s).trim());
  if (phrases.length !== 1) return phrases.length ? [phrases] : [];
  const terms = phrases[0].split(" "), levels = [phrases];
  for (let n = terms.length - 1; n >= 2; n--) levels.push([terms.slice(0, n).join(" ")]);
  return levels;
}

const words = (text) => ` ${fold(text).replace(/[^\p{L}\p{N}+#.]+/gu, " ").trim()}`;

function titleLevel(row, levels) {
  if (!levels.length) return 0;
  const title = words(row[S.F.title]);
  const level = levels.findIndex((phrases) => phrases.some((p) => title.includes(` ${p}`)));
  return level < 0 ? levels.length : level;
}

function compareRows(st) {
  const F = S.F;
  if (st.sort === "salary") {
    return (a, b) => (b[F.salary_max] || b[F.salary_min] || 0) - (a[F.salary_max] || a[F.salary_min] || 0);
  }
  const day = (r) => r[F.posted] || r[F.first_seen];
  return (a, b) => day(a) < day(b) ? 1 : day(a) > day(b) ? -1 : 0;
}

// Count all matches but retain only the first pages in sort order. A stable
// merge in manifest order makes subsequent pages independent of network timing.
// Best match keeps the first pages of each title level, then joins them.
async function searchParts(st, limit, signal, onBatch, index) {
  const keys = new Set(shardsFor(st.role));
  const parts = S.meta.shards.filter((part) => keys.has(part.key));
  const test = compile(st), compare = compareRows(st), levels = titleLevels(st.q), count = jobCounter(st, levels);
  const market = marketCounter();
  let kept = Array.from({ length: levels.length + 1 }, () => []), matches = 0;
  const size = index?.batch || 2, load = index?.load || loadPart;
  for (let i = 0; i < parts.length; i += size) {
    const batch = await Promise.all(parts.slice(i, i + size).map((part) => load(part, signal)));
    if (signal.aborted) return;
    for (const group of batch) {
      const found = index ? index.matches(group) : group.filter(test);
      matches += found.length;
      const byLevel = kept.map(() => []);
      for (const row of found) {
        const level = titleLevel(row, levels);
        count.add(row, level);
        market.add(row);
        byLevel[st.sort === DEFAULT_SORT ? level : 0].push(row);
      }
      kept = kept.map((rows, i) => (byLevel[i].length ? rows.concat(byLevel[i]).sort(compare).slice(0, limit) : rows));
    }
    if (i + size < parts.length) onBatch?.(Math.round((i + size) / parts.length * 100), kept);
  }
  return { rows: kept.flat().slice(0, limit), matches, tally: count.result(), market: market.result() };
}

// What the matching jobs have in common, counted before the rows are cut to the
// first pages. The skill being filtered on is left out: every match has it.
// Count all matches before pagination, independently of the title-phrase tally.
const MIN_RANGES = 30;

function salaryStats(amounts) {
  const n = amounts.length;
  if (n < MIN_RANGES) return { n };
  amounts.sort((a, b) => a - b);
  const quantile = p => {
    const index = (n - 1) * p, lo = Math.floor(index);
    return amounts[lo] + (amounts[Math.ceil(index)] - amounts[lo]) * (index - lo);
  };
  // Equal-width bins across the full sample, including the upper endpoint.
  const min = amounts[0], max = amounts[n - 1];
  const width = Math.max(1, Math.ceil((max - min) / 8));
  const bins = Array.from({length: Math.max(1, Math.ceil((max - min) / width))}, (_, i) =>
    ({start: min + i * width, count: 0}));
  for (const amount of amounts) bins[Math.min(bins.length - 1, Math.floor((amount - min) / width))].count++;
  return { n, q1: quantile(.25), median: quantile(.5), q3: quantile(.75), max, bins };
}

function marketCounter() {
  const { F, lk } = S;
  const end = Date.parse(S.meta.generated_at?.slice(0, 10));
  // Six lead-in days give the first visible day a full trailing week.
  const dates = new Map();
  if (Number.isFinite(end)) {
    for (let i = 65; i >= 0; i--) dates.set(new Date(end - i * DAY_MS).toISOString().slice(0, 10), 0);
  }
  const levels = new Uint32Array(lk.seniority?.length || 0);
  const amounts = new Map();
  let disclosed = 0, dated = 0, jobs = 0;
  return {
    add(row) {
      jobs++;
      const day = row[F.posted];
      if (day) {
        dated++;
        const count = dates.get(day);
        if (count !== undefined) dates.set(day, count + 1);
      }
      levels[row[F.seniority]]++;
      const low = row[F.salary_min], high = row[F.salary_max];
      if (!(low > 0 || high > 0)) return;
      disclosed++;
      if (!(low > 0 && high >= low)) return;
      const code = lk.currency[row[F.currency]];
      if (!code) return;
      const currency = code === "R$" ? "BRL" : code;
      if (!amounts.has(currency)) amounts.set(currency, []);
      amounts.get(currency).push((low + high) / 2);
    },
    result() {
      const series = Array.from(dates, ([date, jobs]) => ({ date, jobs }));
      const days = series.slice(6).map((d, i) => ({
        ...d, average: series.slice(i, i + 7).reduce((sum, day) => sum + day.jobs, 0) / 7,
      }));
      const salaries = Array.from(amounts, ([currency, values]) => ({ currency, ...salaryStats(values) }))
        .sort((a, b) => b.n - a.n || a.currency.localeCompare(b.currency));
      const seniority = Array.from(levels, (value, i) => ({ label: lk.seniority[i] === "vp" ? "VP" : pretty(lk.seniority[i]) || "Not stated", value }))
        .filter(item => item.value).sort((a, b) => b.value - a.value);
      return {jobs, dated, disclosed, days, salaries, seniority};
    },
  };
}

function renderMarket(market) {
  S.market = market;
  const panel = $("market");
  panel.hidden = !market?.jobs;
  if (panel.hidden) return;
  $("market-count").textContent = `All ${fmt(market.jobs)} matching ${market.jobs === 1 ? "job" : "jobs"}`;
  if (!panel.open) return;
  const {jobs, disclosed, dated, salaries, seniority, days} = market;
  const coverage = n => {
    const share = n / jobs * 100;
    const percent = n && share < 0.1 ? "<0.1%" : n < jobs && share > 99.9 ? ">99.9%" : `${+share.toFixed(1)}%`;
    return `${fmt(n)} of ${fmt(jobs)} (${percent})`;
  };
  $("market-pay").textContent = `${coverage(disclosed)} list pay, including minimum-only or maximum-only figures.`;
  $("market-dates").textContent = `${coverage(dated)} have a posting date. Counts cover currently indexed jobs only.`;
  const select = $("market-currency");
  select.hidden = !salaries.length;
  select.replaceChildren(...salaries.map(s => option(s.currency, s.currency)));
  select.onchange = () => renderSalary(salaries[select.selectedIndex]);
  renderSalary(salaries[0]);
  bars($("market-levels"), seniority);
  daysChart($("market-days"), days);
}

function renderSalary(stats) {
  const note = $("market-sample"), chart = $("market-histogram"), summary = $("market-stats");
  chart.replaceChildren();
  summary.replaceChildren();
  if (!stats?.bins) {
    const sample = stats ? `${fmt(stats.n)} complete ranges in ${stats.currency}.` : "No complete ranges with a known currency.";
    note.textContent = `${sample} At least ${MIN_RANGES} are needed per currency.`;
    return;
  }
  const {currency, n, bins, max, q1, median, q3} = stats;
  const pay = v => Math.round(v).toLocaleString("en-US");
  note.textContent = `Annual midpoints of ${fmt(n)} complete ranges in ${currency}.`;
  summary.innerHTML = [["25th percentile", q1], ["Median", median], ["75th percentile", q3]]
    .map(([label, value]) => `<div><span>${label}</span><strong>${pay(value)}</strong></div>`).join("");
  const peak = Math.max(...bins.map(b => b.count));
  chart.innerHTML = bins.map(({start, count}, i) => {
    const next = bins[i + 1];
    const range = next ? `${fmt(start)} to under ${fmt(next.start)}` : `${fmt(start)} to ${fmt(max)}`;
    const desc = esc(`${currency} ${range} · ${fmt(count)} jobs`);
    return `<span class="bucket" data-tip="${desc}" aria-label="${desc}" role="img">
      <small>${fmt(count)}</small><i style="height:${count / peak * 90}px"></i></span>`;
  }).join("") + `<div class="limits"><span>${fmt(bins[0].start)}</span><span>${fmt(max)}</span></div>`;
  bindTips(chart);
}

function newTally(st, phrases = []) {
  const lk = S.lk;
  return {
    st, phrases: phrases.map((text) => ({ text, jobs: 0 })), jobs: 0, withSkill: 0, skip: st.skill ? lk.skills.indexOf(st.skill.toLowerCase()) : -1,
    skills: new Uint32Array(lk.skills.length), companies: new Uint32Array(lk.company.length),
    countries: new Uint32Array(lk.country.length), workplaces: new Uint32Array(lk.workplace.length),
  };
}

function countRow(t, row) {
  const required = row[S.F.skills];
  let any = false;
  const add = (skill) => { if (skill !== t.skip) { t.skills[skill]++; any = true; } };
  required.forEach(add);
  for (const skill of row[S.F.preferred_skills]) if (!required.includes(skill)) add(skill);
  if (any) t.withSkill++;
  t.companies[row[S.F.company]]++;
  t.countries[row[S.F.country]]++;
  t.workplaces[row[S.F.workplace]]++;
  t.jobs++;
}

// The insights describe the jobs with the phrase in the title when there are
// enough of them, else every match. One word alone is often a company: no phrase.
const PHRASE_MIN_SHARE = 0.1;

function jobCounter(st, levels) {
  const all = newTally(st), isPhrase = levels[0]?.length > 1 || levels[0]?.[0].includes(" ");
  const tallies = isPhrase ? levels.map((phrases) => newTally(st, phrases)) : [];
  return {
    add(row, level) {
      countRow(all, row);
      if (level >= tallies.length) return;
      for (const t of tallies.slice(level)) countRow(t, row);
      const { phrases } = tallies[level];
      if (phrases.length < 2) return;
      const title = words(row[S.F.title]);
      for (const p of phrases) if (title.includes(` ${p.text}`)) p.jobs++;
    },
    result: () => tallies.find((t) => t.jobs && t.jobs >= all.jobs * PHRASE_MIN_SHARE) || all,
  };
}

// One entry per category, with the counts of its part files added up.
function categories(meta) {
  const byKey = new Map();
  for (const s of meta.shards) {
    const c = byKey.get(s.key);
    if (c) c.count += s.count;
    else byKey.set(s.key, { key: s.key, label: s.label, tech: s.tech, count: s.count });
  }
  return [...byKey.values()];
}

function shardsFor(role) {
  const keys = categories(S.meta).map((c) => c.key);
  if (role === ALL) return keys;
  if (role === TECH) return categories(S.meta).filter((c) => c.tech).map((c) => c.key);
  return [role];
}

// ---------------------------------------------------------------------------
// Filters
// ---------------------------------------------------------------------------
const CONTROLS = {
  q: "q", role: "f-role", region: "f-region", country: "f-country", wp: "f-workplace",
  sen: "f-seniority", posted: "f-posted", skill: "f-skill", sort: "f-sort",
};
const CHECKS = { sal: "f-salary", visa: "f-visa" };
const VISA_OFFERED = 1;  // export.VISA_CODES

function readState() {
  const st = {};
  for (const [k, id] of Object.entries(CONTROLS)) st[k] = $(id).value.trim();
  for (const [k, id] of Object.entries(CHECKS)) st[k] = $(id).checked;
  return st;
}

function writeState(st) {
  for (const [k, id] of Object.entries(CONTROLS)) if (k in st) $(id).value = st[k];
  for (const [k, id] of Object.entries(CHECKS)) if (k in st) $(id).checked = Boolean(st[k]);
}

function stateToHash(st) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(st)) {
    if (v === true) p.set(k, "1");
    else if (v && !(k === "role" && v === ALL) && !(k === "sort" && v === DEFAULT_SORT)) p.set(k, v);
  }
  const s = p.toString();
  history.replaceState(null, "", s ? `#${s}` : location.pathname + location.search);
}

function hashToState() {
  const p = new URLSearchParams(location.hash.slice(1));
  // Every control gets a value, so a link without a filter clears that filter.
  const st = {};
  for (const k of Object.keys(CONTROLS)) st[k] = p.get(k) || "";
  st.role = st.role || ALL;
  st.sort = st.sort || DEFAULT_SORT;
  for (const k of Object.keys(CHECKS)) st[k] = p.get(k) === "1";
  return st;
}

// With no filter set, the newest jobs (latest.json) answer the page, so the
// category files (tens of MB) are downloaded only once a visitor searches,
// filters or asks for the full list.
function isDefault(st) {
  return Object.entries(st).every(([k, v]) => !v || (k === "role" && v === ALL) || (k === "sort" && v === DEFAULT_SORT));
}

// Number of filters in use, including those hidden on narrow screens.
function activeFilters(st) {
  return Object.entries(st).filter(([k, v]) => v && k !== "q" && k !== "sort" && !(k === "role" && v === ALL)).length;
}

// The place and category a visitor chose come back on their next visit.
const SAVED = "jobsindex.filters";
const SAVED_KEYS = ["role", "region", "country", "wp"];

function saveFilters(st) {
  const p = new URLSearchParams();
  for (const k of SAVED_KEYS) if (st[k] && !(k === "role" && st[k] === ALL)) p.set(k, st[k]);
  try { localStorage.setItem(SAVED, p.toString()); } catch { /* storage blocked */ }
}

function savedFilters() {
  try { return localStorage.getItem(SAVED) || ""; } catch { return ""; }
}

function option(value, text) {
  const o = document.createElement("option");
  o.value = value;
  o.textContent = text;
  return o;
}

function fillSelect(id, anyText, entries) {
  const el = $(id);
  el.replaceChildren(option("", anyText), ...entries.map(([v, t]) => option(v, t)));
}

function buildControls() {
  const lk = S.lk, meta = S.meta;
  const techCount = meta.shards.filter((s) => s.tech).reduce((a, s) => a + s.count, 0);
  const byName = categories(meta).sort((a, b) => (a.key === "other") - (b.key === "other") || a.label.localeCompare(b.label));
  $("f-role").replaceChildren(
    option(ALL, "Category"),
    option(TECH, `All tech jobs (${fmt(techCount)})`),
    ...byName.map((s) => option(s.key, `${s.label} (${fmt(s.count)})`)),
  );
  const shortcuts = new Map([
    [ALL, "All categories"], ["data_ai", "Data & AI"], ["software_engineering", "Software"],
    ["design_creative", "Design"], ["marketing", "Marketing"], ["sales", "Sales"],
    ["customer_success", "Customer support"], ["finance", "Finance"],
  ]);
  const group = $("categories");
  for (const [key, text] of shortcuts) {
    if (key !== ALL && !byName.some((c) => c.key === key)) continue;
    const button = document.createElement("button");
    button.type = "button";
    button.value = key;
    button.textContent = text;
    button.addEventListener("click", () => {
      if ($("f-role").value === key) return;
      $("f-role").value = key;
      apply();
    });
    group.append(button);
  }
  group.hidden = group.children.length < 2;

  const regionCounts = Object.fromEntries(S.ins.by_region.map((r) => [r.region, r.jobs]));
  fillSelect("f-region", "Anywhere", lk.region.slice(1).map((r) => [r, `${label.region(r)} (${fmt(regionCounts[r] || 0)})`]));
  fillSelect("f-country", "Any country", lk.country.slice(1)
    .map((c) => [c, label.country(c)])
    .sort((a, b) => a[1].localeCompare(b[1])));
  fillSelect("f-workplace", "Workplace", lk.workplace.slice(1).map((w) => [w, pretty(w)]));
  fillSelect("f-seniority", "Seniority", lk.seniority.slice(1).map((s) => [s, pretty(s)]));
  $("skill-list").replaceChildren(...lk.skills.slice(1).map((s) => option(s, "")));
}

function compile(st) {
  const lk = S.lk, F = S.F;
  const idx = (table, value) => (value ? lk[table].indexOf(value) : -1);
  const techIdx = new Set(lk.tech_categories.map((c) => lk.category.indexOf(c)));
  const roleIdx = st.role === TECH || st.role === ALL ? -1 : idx("category", st.role);
  const region = idx("region", st.region);
  const country = idx("country", st.country);
  const wp = idx("workplace", st.wp);
  const sen = idx("seniority", st.sen);
  const skill = st.skill ? lk.skills.indexOf(st.skill.toLowerCase()) : -1;
  const anyOf = searches(st.q).map((s) => fold(s).split(/\s+/));
  // With Remote chosen, a country also finds the jobs elsewhere that name it as a
  // place to work from. Wider labels (LATAM, worldwide) are too often wrong.
  const remote = st.wp === "remote" ? wp : -1;

  let since = "";
  if (st.posted) {
    const d = new Date(S.meta.generated_at);
    d.setUTCDate(d.getUTCDate() - Number(st.posted));
    since = d.toISOString().slice(0, 10);
  }
  const unknownSkill = Boolean(st.skill) && skill < 0;

  return (row) => {
    if (unknownSkill) return false;
    if (st.role === TECH && !techIdx.has(row[F.category])) return false;
    if (roleIdx >= 0 && row[F.category] !== roleIdx) return false;
    if (region >= 0 && row[F.region] !== region) return false;
    if (country >= 0 && row[F.country] !== country
      && !(remote >= 0 && row[F.eligible_countries].includes(country))) return false;
    if (wp >= 0 && row[F.workplace] !== wp) return false;
    if (sen >= 0 && row[F.seniority] !== sen) return false;
    if (since && (row[F.posted] || row[F.first_seen]) < since) return false;
    if (skill >= 0 && !row[F.skills].includes(skill) && !row[F.preferred_skills].includes(skill)) return false;
    if (st.sal && !row[F.salary_max] && !row[F.salary_min]) return false;
    if (st.visa && row[F.visa] !== VISA_OFFERED) return false;
    if (anyOf.length) {
      const text = fold(`${row[F.title]} ${lk.company[row[F.company]]} ${lk.location[row[F.location]]}`);
      if (!anyOf.some((terms) => terms.every((t) => text.includes(t)))) return false;
    }
    return true;
  };
}

function syncFilters(st) {
  const active = activeFilters(st);
  $("filter-label").textContent = active ? `All filters (${active})` : "All filters";
  $("reset").hidden = isDefault(st);
  $("list-title").textContent = isDefault(st) ? "Latest jobs" : "Search results";
  const group = $("categories");
  for (const button of group.children) {
    const selected = button.value === st.role;
    button.setAttribute("aria-pressed", String(selected));
    if (selected) {
      const left = button.offsetLeft - group.scrollLeft;
      if (left < 0 || left + button.offsetWidth > group.clientWidth) group.scrollLeft = button.offsetLeft - 4;
    }
  }
  for (const el of document.querySelectorAll(".quick select")) {
    el.classList.toggle("chosen", el.selectedIndex > 0);
    el.title = el.selectedOptions[0]?.textContent || "";
  }
  if (st.skill || st.region) setFiltersOpen(true);
}

function searchProgress(percent) {
  const bar = $("search-progress");
  bar.hidden = percent == null;
  $("percent").hidden = !percent;
  if (bar.hidden) return;
  if (percent) bar.setAttribute("aria-valuenow", percent);
  else bar.removeAttribute("aria-valuenow");
  bar.style.setProperty("--progress", percent + "%");
  $("percent").textContent = percent + "%";
}

let searchTimer;
async function apply(event, keepShown = 0) {
  clearTimeout(searchTimer);
  searchTimer = null;
  S.pending?.abort();
  const request = new AbortController();
  S.pending = request;
  const st = readState();
  S.searchKey = JSON.stringify(st);
  stateToHash(st);
  saveFilters(st);
  syncFilters(st);
  if (!keepShown) {
    renderJobInsights(null);
    searchProgress(null);
    // A new query always gets its own preview, even after a completed search.
    const compare = compareRows(st), levels = st.sort === DEFAULT_SORT ? titleLevels(st.q) : [];
    const preview = S.latest.filter(compile(st))
      .sort((a, b) => titleLevel(a, levels) - titleLevel(b, levels) || compare(a, b));
    S.partial = true;
    render(st, preview, preview.length);
    if (S.latest.length && isDefault(st) && !S.wantAll) return;
  }
  const previous = keepShown || S.shown;
  $("ji-panel").setAttribute("aria-busy", "true");
  $("more").hidden = true;
  if (keepShown) $("count").textContent = "Loading more jobs…";
  searchProgress(0);
  try {
    const result = await runSearch(st, previous, request.signal, (percent, early) => {
      searchProgress(percent);
      if (early && !S.shown) {
        loadCards(early, request.signal).then(() => {
          if (request.signal.aborted || !S.partial || S.shown) return;
          render(st, early, early.length);
          $("more").hidden = true;
        }).catch(() => {}); // A failed preview must not stop the full query.
      }
    }, !keepShown && !S.shown);
    if (request.signal.aborted) return;
    S.partial = false;
    render(st, result.rows, result.matches, previous);
    renderJobInsights(result.tally);
    renderMarket(result.market);
    if (!keepShown) {
      rememberSearch(st);
      if (!$("tab-saved").hidden) renderLibrary();
    }
  } catch (err) {
    if (request.signal.aborted) return;
    request.abort();
    renderJobInsights(null);
    if (!S.shown) $("results").replaceChildren();
    console.error(err);
    const retry = document.createElement("button");
    retry.type = "button";
    retry.textContent = "Retry";
    retry.onclick = () => apply(null, keepShown);
    $("count").replaceChildren(S.shown ? "Only some jobs loaded. " : "Could not load jobs. ", retry);
  } finally {
    if (S.pending === request) searchProgress(null);
  }
}

function render(st, out, matches, keepShown = 0) {
  const F = S.F;
  $("preview-note").hidden = !S.partial || !isDefault(st) || S.wantAll || !S.latest.length;
  $("preview-hint").hidden = !out.length;
  S.matches = matches;
  S.filtered = out;
  S.shown = 0;
  $("results").replaceChildren();
  if (!S.partial) $("count").textContent = `${fmt(matches)} job${matches === 1 ? "" : "s"}`;
  else if (isDefault(st) && !S.wantAll && S.latest.length) $("count").textContent = "";
  else $("count").textContent = out.length
    ? `${Math.min(PAGE, out.length)} early ${out.length === 1 ? "match" : "matches"} · Searching for more…`
    : "Searching jobs…";
  renderMore();
  while (S.shown < Math.min(keepShown, out.length)) renderMore();
  if (!out.length) {
    sideId = "";
    $("side-job").innerHTML = `<p class="muted">No job selected.</p>`;
  } else if (!out.slice(0, S.shown).some((r) => r[F.id] === sideId)) {
    sideId = "";
    showSide(out[0][F.id]);
  } else {
    document.querySelector(`.job[data-id="${CSS.escape(sideId)}"]`)?.classList.add("active");
  }
}

// ---------------------------------------------------------------------------
// Insights for these jobs: small charts about the current search
// ---------------------------------------------------------------------------
const JI_SHORT = 4, JI_LONG = 8;  // rows per chart, closed and after "Show more"
const JI_MIN_JOBS = 100;          // below this, percentages would look more exact than they are
const JI_MIN_COVERAGE = 0.25;     // the skill list is mostly tech: below this it misses too much to rank
const WORKPLACES = ["remote", "hybrid", "onsite"];

function topCounts(counts, names, text = (name) => name) {
  return Array.from(counts, (n, i) => ({ key: names[i], value: n }))
    .filter((it) => it.value && it.key)
    .sort((a, b) => b.value - a.value)
    .slice(0, JI_LONG)
    .map((it) => ({ ...it, label: text(it.key) }));
}

// A chart is left empty when a filter already fixes its answer.
function summarize(t) {
  const lk = S.lk, coverage = t.jobs ? t.withSkill / t.jobs : 0, percent = t.jobs >= JI_MIN_JOBS;
  return {
    jobs: t.jobs, coverage, percent,
    skills: coverage >= JI_MIN_COVERAGE ? topCounts(t.skills, lk.skills) : [],
    companies: topCounts(t.companies, lk.company),
    countries: t.st.country ? [] : topCounts(t.countries, lk.country, label.country)
      .filter((it) => !percent || pct(it.value / t.jobs) !== "0%"),
    workplaces: t.st.wp ? [] : WORKPLACES.map((key) => ({ key, value: t.workplaces[lk.workplace.indexOf(key)] || 0 })),
  };
}

function leadText(t, s) {
  const jobs = `${fmt(s.jobs)} job${s.jobs === 1 ? "" : "s"}`;
  const several = t.phrases.length > 1;
  const names = t.phrases.map((p) => `“${p.text}”${several ? ` (${fmt(p.jobs)})` : ""}`);
  const which = several ? `${names.slice(0, -1).join(", ")} or ${names.at(-1)}` : names[0];
  return (which ? `About the ${jobs} with ${which} in the title.` : `About these ${jobs}.`)
    + (s.skills.length ? "" : ` Skills are left out: only ${pct(s.coverage)} name one we can detect.`);
}

// Called with null when there is no completed search to describe.
function renderJobInsights(t) {
  const panel = $("ji-panel"), open = $("ji-toggle").getAttribute("aria-expanded") === "true";
  S.tally = t;
  if (!t) renderMarket(null);
  panel.setAttribute("aria-busy", "false");
  panel.hidden = !t?.jobs;
  if (panel.hidden) return;

  const s = summarize(t), filtered = t.skip > 0 ? S.lk.skills[t.skip] : "";
  const share = (n) => (s.percent ? pct(n / s.jobs) : fmt(n));
  const chart = (id, items, value, onPick) => {
    $(id).parentElement.hidden = !items.length;
    bars($(id), items.slice(0, open ? JI_LONG : JI_SHORT).map((it) => ({
      ...it, tip: `${it.label}: ${fmt(it.value)} of ${fmt(s.jobs)} jobs (${pct(it.value / s.jobs)})`,
    })), { value, onPick: (it) => { onPick(it.key); apply(); } });
  };
  panel.classList.toggle("open", open);
  $("ji-toggle").textContent = open ? "Show less" : "Show more";
  $("ji-lead").textContent = leadText(t, s);
  $("ji-skills-title").textContent = filtered ? `Skills asked along with ${filtered}` : "Skills asked for";
  chart("ji-skills", s.skills, share, (key) => { $("f-skill").value = key; });
  chart("ji-companies", s.companies, fmt, addSearchText);
  chart("ji-countries", s.countries, share, (key) => { $("f-country").value = key; });
  workplaceMix($("ji-workplace"), s, share);
  $("ji-note").hidden = !open || !s.skills.length;
  $("ji-note").textContent = `${pct(s.coverage)} of these jobs name ${filtered ? "another" : "a"} skill we can detect, required or nice to have.`
    + (s.percent ? "" : ` Counts are shown instead of percentages below ${JI_MIN_JOBS} jobs.`);
}

// One bar split by workplace; colors follow the workplace, as in the Insights tab.
function workplaceMix(el, s, share) {
  const stated = s.workplaces.reduce((sum, it) => sum + it.value, 0);
  el.parentElement.hidden = !stated;
  const parts = [
    ...s.workplaces.map((it, i) => ({ text: pretty(it.key), value: it.value, cls: `s${i + 1}` })),
    { text: "Not stated", value: s.jobs - stated, cls: "s0" },
  ].filter((it) => it.value);
  el.innerHTML = `<div class="stack" role="img" aria-label="${esc(parts.map((it) => `${it.text} ${share(it.value)}`).join(", "))}">${parts.map((it) => `
      <span class="${it.cls}" style="flex:${it.value}" data-tip="${esc(`${it.text}: ${fmt(it.value)} of ${fmt(s.jobs)} jobs (${pct(it.value / s.jobs)})`)}"></span>`).join("")}</div>
    <div class="legend">${parts.map((it) => `<span><i class="${it.cls}"></i>${it.text} <b>${share(it.value)}</b></span>`).join("")}</div>`;
  bindTips(el);
}

function addSearchText(text) {
  const add = (s) => (fold(s).includes(fold(text)) ? s : `${s} ${text}`);
  $("q").value = searches($("q").value).map(add).join(" + ") || text;
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------
function ago(day) {
  if (!day) return "";
  const ref = new Date(S.meta.generated_at.slice(0, 10) + "T00:00:00Z");
  const days = Math.round((ref - new Date(day + "T00:00:00Z")) / 86400000);
  if (days <= 0) return "today";
  if (days === 1) return "yesterday";
  if (days < 31) return `${days} days ago`;
  return day;
}

function money(min, max, currency) {
  const k = (n) => (n >= 1000 ? `${Math.round(n / 1000)}k` : String(n));
  if (!min && !max) return "";
  const range = min && max && min !== max ? `${k(min)}–${k(max)}` : k(max || min);
  return `${currency || ""} ${range}/yr`.trim();
}

function safeLink(url) {
  return /^https?:\/\//i.test(url) ? url : "#";
}

// Where a job was read from, shown on each card. Keep in step with
// SOURCE_LABELS and BOARD_SOURCES in pipeline/publish/seo.py.
const SOURCE_LABELS = {
  workday: "Workday", gupy: "Gupy", greenhouse: "Greenhouse", solides: "Sólides", paylocity: "Paylocity",
  smartrecruiters: "SmartRecruiters", ashby: "Ashby", softgarden: "softgarden", icims: "iCIMS", pageup: "PageUp",
  jobvite: "Jobvite", lever: "Lever", lever_eu: "Lever", bamboohr: "BambooHR", rippling: "Rippling",
  oracle: "Oracle Recruiting", inhire: "Inhire", epam: "EPAM careers", amazon: "Amazon careers", ibm: "IBM careers", nav: "NAV Arbeidsplassen", usajobs: "USAJOBS", adp_wfn: "ADP Workforce Now", isolved: "isolved Hire", hireology: "Hireology", harri: "Harri", manatal: "Manatal", capgemini: "Capgemini careers", globant: "Globant careers", agileengine: "AgileEngine careers", jobstream: "JobStream (Arbetsförmedlingen)", getonbrd: "Get on Board", teaching_vacancies: "Teaching Vacancies", teamtailor: "Teamtailor", pandape: "Pandapé",
  workable: "Workable", recruitee: "Recruitee", eightfold: "Eightfold", personio: "Personio", breezy: "Breezy HR",
  join: "JOIN", quickin: "Quickin", successfactors_rmk: "SuccessFactors", "jobicy.com": "Jobicy",
  "www.python.org": "python.org", "remotive.com": "Remotive", fullstack: "Fullstack careers",
  github_br: "GitHub community boards", superestagios: "Super Estágios", ciee: "CIEE", taqe: "Taqe",
  mercor: "Mercor", outlier: "Outlier", alignerr: "Alignerr", micro1: "micro1", turing_work: "Turing",
};
const BOARD_SOURCES = new Set(["jobicy.com", "Jobicy", "Empllo", "WeWorkRemotely", "WorkingNomads", "remotive.com",
  "www.python.org", "Reddit/r/remotejobs", "Reddit/r/forhire", "github_br", "superestagios", "ciee", "taqe"]);

function trustLine(row) {
  const src = S.lk.source[row[S.F.source]];
  const parts = [];
  if (src) parts.push(`via ${SOURCE_LABELS[src] || src}${BOARD_SOURCES.has(src) ? " (job board)" : ""}`);
  try { parts.push(new URL(row[S.F.link]).hostname.replace(/^www\./, "")); } catch { /* no link */ }
  if (row[S.F.first_seen]) parts.push(`first seen ${ago(row[S.F.first_seen])}`);
  return parts.join(" · ");
}

// Employer artwork is not part of the export. Keep identifiers local and stable.
function companyMark(company) {
  const initials = company.split(/\s+/).slice(0, 2).map((word) => Array.from(word)[0]).join("");
  return `<span aria-hidden="true" class="mark tone-${company.codePointAt(0) % 6}">${esc(initials.toUpperCase())}</span>`;
}

function jobInfo(row) {
  const F = S.F, lk = S.lk;
  const skills = row[F.skills].slice(0, 8).map((s) => lk.skills[s]);
  const wp = lk.workplace[row[F.workplace]];
  const sen = lk.seniority[row[F.seniority]];
  const emp = lk.employment_type[row[F.employment_type]], country = $("f-country").value;
  const years = row[F.min_years];
  const pay = money(row[F.salary_min], row[F.salary_max], lk.currency[row[F.currency]]);
  const place = lk.location[row[F.location]] || label.country(lk.country[row[F.country]]) || "Location not stated";
  const day = row[F.posted] || row[F.first_seen];

  const company = lk.company[row[F.company]] || "Unknown company";
  const workplace = wp ? `<span class="chip tag${wp === "remote" ? " remote" : ""}">${esc(pretty(wp))}</span>` : "";
  const tags = [
    sen && `<span class="chip tag">${esc(pretty(sen))}</span>`,
    emp && `<span class="chip tag">${esc(pretty(emp))}</span>`,
    row[F.visa] === VISA_OFFERED ? `<span class="chip tag">Visa offered</span>` : "",
    country && lk.country[row[F.country]] !== country && `<span class="chip tag">Open to ${esc(label.country(country))}</span>`,
  ].filter(Boolean).join("");

  const extra = [pay, years ? `${years}+ yrs` : ""].filter(Boolean).join(" · ");
  const when = day ? `${row[F.posted] ? "Posted" : "Seen"} ${ago(day)}` : "";
  return {
    id: esc(row[F.id]), url: esc(safeLink(row[F.link])), title: esc(cleanTitle(row[F.title])),
    company: esc(company), mark: companyMark(company), place: esc(place), when: esc(when),
    extra: esc(extra), tags, workplace, source: esc(trustLine(row)),
    skills: skills.map((s) => `<button type="button" class="chip" data-skill="${esc(s)}">${esc(s)}</button>`).join(""),
  };
}

function jobHTML(row) {
  const j = jobInfo(row);
  const summary = row[S.F.has_summary]
    ? `<button type="button" class="link sum-btn" data-sum="${j.id}" aria-expanded="false">Summary ▾</button><div class="sum" id="sum-${j.id}" hidden></div>`
    : "";
  return `<li class="job" data-id="${j.id}">
    <div class="job-row">
      ${j.mark}
      <div class="job-title">
        <h2><a href="${j.url}" target="_blank" rel="noopener nofollow">${j.title}</a></h2>
        <div class="line">${j.company} · ${j.place}</div>
      </div>
      ${saveButton(row[S.F.id], row[S.F.title])}
      <div class="job-time">${j.workplace}<span>${j.when}</span></div>
    </div>
    ${j.extra ? `<div class="pay-line">${j.extra}</div>` : ""}
    <p class="src">${j.source}</p>
    <div class="chips">${j.tags}${j.skills}</div>
    <button type="button" class="link cv-job" data-cv="${j.id}">Check my CV</button>
    ${summary}
  </li>`;
}

function detailHTML(row) {
  const j = jobInfo(row);
  return `<div class="detail-head">${j.mark}<strong>${j.company}</strong><span>${j.when}</span></div>
    <h2>${j.title}</h2>
    <div class="chips"><span class="place">${j.place}</span>${j.workplace}${j.tags}</div>
    ${j.extra ? `<p class="pay-line">${j.extra}</p>` : ""}
    <div class="actions">
      ${saveButton(row[S.F.id], row[S.F.title])}
      <a class="primary" href="${j.url}" target="_blank" rel="noopener nofollow">View original posting ↗</a>
      <button type="button" class="copy" data-copy="${j.url}">
        <svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path d="m9 15 6-6m-5 0 4-4a4 4 0 1 1 6 6l-4 4m-2 0-4 4a4 4 0 1 1-6-6l4-4"/></svg>
        <span aria-live="polite">Copy link</span>
      </button>
    </div>
    <div class="sum"><p class="muted">Loading…</p></div>
    ${j.skills ? `<h3>Skills</h3><div class="chips">${j.skills}</div>` : ""}
    <p class="src">${j.source}</p>`;
}

function renderMore() {
  const next = S.filtered.slice(S.shown, S.shown + PAGE);
  S.shown += next.length;
  if (!S.filtered.length) {
    $("results").innerHTML = S.partial
      ? '<li class="loading-cards" aria-hidden="true"></li>'
      : '<li class="empty">No jobs match these filters. Try removing one.</li>';
  } else {
    refreshSnapshots(next);
    const html = next.map(jobHTML);
    // Narrow screens have no side panel: show the contact card once in the list.
    if (S.shown === next.length && hasContact() && html.length > 5) {
      html.splice(5, 0, `<li class="cta narrow-only">${contactHTML()}</li>`);
    }
    $("results").insertAdjacentHTML("beforeend", html.join(""));
  }
  const left = S.matches - S.shown;
  // At the end of the newest jobs, the button offers the full list.
  const offerAll = S.partial && left <= 0 && S.filtered.length > 0;
  $("more").hidden = left <= 0 && !offerAll;
  $("more").textContent = offerAll ? `Show all ${fmt(S.meta.total_jobs)} jobs` : `Show more (${fmt(left)} left)`;
}

// ---------------------------------------------------------------------------
// CV review (WhatsApp) and job summaries
// ---------------------------------------------------------------------------
function waLink(text) {
  const phone = S.cfg.whatsapp_number;
  if (!phone) return "";
  const message = text || S.cfg.whatsapp_message || "";
  return `https://wa.me/${encodeURIComponent(phone)}${message ? `?text=${encodeURIComponent(message)}` : ""}`;
}

function hasContact() {
  return Boolean(S.cfg.whatsapp_number || S.cfg.linkedin_url);
}

function contactHTML() {
  const wa = waLink();
  const linkedin = S.cfg.linkedin_url;
  return `<strong>${esc(S.cfg.cv_review_title || "Need help with your CV?")}</strong>
    <p>${esc(S.cfg.cv_review_text || "")}</p>
    <div class="contact-links">
      ${wa ? `<a class="pill wa" href="${esc(wa)}" target="_blank" rel="noopener">Message me on WhatsApp</a>` : ""}
      ${linkedin ? `<a class="pill" href="${esc(linkedin)}" target="_blank" rel="noopener">${LINKEDIN_ICON} LinkedIn</a>` : ""}
    </div>`;
}

const LINKEDIN_ICON = `<svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true"><path fill="currentColor" d="M20.45 20.45h-3.56v-5.57c0-1.33-.02-3.04-1.85-3.04-1.86 0-2.14 1.45-2.14 2.94v5.67H9.35V9h3.41v1.56h.05c.48-.9 1.64-1.85 3.37-1.85 3.6 0 4.27 2.37 4.27 5.46v6.28zM5.34 7.43a2.06 2.06 0 1 1 0-4.13 2.06 2.06 0 0 1 0 4.13zM7.12 20.45H3.56V9h3.56v11.45zM22.22 0H1.77C.79 0 0 .77 0 1.73v20.54C0 23.23.79 24 1.77 24h20.45c.98 0 1.78-.77 1.78-1.73V1.73C24 .77 23.2 0 22.22 0z"/></svg>`;

// Summaries live in their own Pages repo (config.json details_url) so each repo
// stays under the 1 GB limit. Sites published before the split, and the minute
// after a publish while Pages deploys, still have them under data/v2.
async function getDetailsBucket(bucket) {
  const base = S.cfg.details_url;
  if (base) {
    try {
      const res = await fetch(`${base}details/${bucket}.json`, { cache: "no-cache" });
      if (res.ok) return await res.json();
      if (res.status === 404) {
        const packed = await fetch(`${base}details/${bucket}.json.gz`, { cache: "no-cache" });
        if (packed.ok) {
          const bytes = new Uint8Array(await packed.arrayBuffer());
          const body = new Blob([bytes]).stream();
          return await new Response(bytes[0] === 31 && bytes[1] === 139
            ? body.pipeThrough(new DecompressionStream("gzip")) : body).json();
        }
      }
    } catch { /* fall back below */ }
  }
  return getJSON(`details/${bucket}.json`);
}

function loadDetails(id) {
  const bucket = id.slice(0, 2);
  if (!S.details.has(bucket)) {
    if (S.details.size >= 8) S.details.delete(S.details.keys().next().value);
    S.details.set(bucket, getDetailsBucket(bucket).catch((err) => {
      S.details.delete(bucket);
      throw err;
    }));
  }
  return S.details.get(bucket).then((b) => b[id]);
}

function summaryHTML(sum, row, inline = true) {
  const list = (title, items) => (items && items.length
    ? `<h3>${title}</h3><ul>${items.map((i) => `<li>${esc(i)}</li>`).join("")}</ul>` : "");
  const body = sum ? `${sum.o ? `<h3>About the role</h3><p>${esc(sum.o)}</p>` : ""}
    ${list("What you'll do", sum.d)}${list("What they ask for", sum.r)}`
    : '<p class="muted">No summary available for this job.</p>';
  return body + (inline ? `<p class="sum-actions"><a href="${esc(safeLink(row[S.F.link]))}" target="_blank" rel="noopener nofollow">Read the full posting ↗</a></p>` : "");
}

async function toggleSummary(btn) {
  const id = btn.dataset.sum;
  const box = document.getElementById(`sum-${id}`);
  const open = btn.getAttribute("aria-expanded") === "true";
  btn.setAttribute("aria-expanded", String(!open));
  btn.textContent = open ? "Summary ▾" : "Hide summary ▴";
  box.hidden = open;
  if (open || box.dataset.ready) return;
  box.innerHTML = `<p class="muted">Loading…</p>`;
  const row = rowById(id);
  try {
    box.innerHTML = summaryHTML(await loadDetails(id), row);
    box.dataset.ready = "1";
  } catch (err) {
    console.error(err);
    box.innerHTML = `<p class="muted">Could not load the summary. Try again.</p>`;
  }
}

// Wide screens with a mouse get the side panel; others keep inline summaries.
const WIDE = typeof window !== "undefined" && window.matchMedia("(min-width: 960px) and (hover: hover)");
let sideId = "";

function rowById(id) {
  return S.filtered.find((r) => r[S.F.id] === id);
}

async function showSide(id) {
  if (!WIDE.matches || !id || id === sideId) return;
  const row = rowById(id);
  if (!row) return;
  sideId = id;
  const F = S.F;
  document.querySelectorAll(".job.active").forEach((el) => el.classList.remove("active"));
  document.querySelector(`.job[data-id="${CSS.escape(id)}"]`)?.classList.add("active");

  const box = $("side-job");
  box.innerHTML = detailHTML(row);
  box.parentElement.scrollTop = 0;
  const summary = box.querySelector(".sum");
  try {
    const sum = row[F.has_summary] ? await loadDetails(id) : null;
    if (sideId === id) summary.innerHTML = summaryHTML(sum, row, false);
  } catch (err) {
    console.error(err);
    if (sideId === id) summary.innerHTML = `<p class="muted">Could not load the summary.</p>`;
  }
}

function syncLayout() {
  document.body.classList.toggle("wide", WIDE.matches);
  sideId = "";
  if (WIDE.matches && S.filtered.length) showSide(S.filtered[0][S.F.id]);
}

// ---------------------------------------------------------------------------
// Insights
// ---------------------------------------------------------------------------
const tip = {
  show(e, text) { const t = $("tip"); t.textContent = text; t.hidden = false; this.move(e); },
  move(e) { const t = $("tip"); t.style.left = `${e.clientX + 12}px`; t.style.top = `${e.clientY + 12}px`; },
  hide() { $("tip").hidden = true; },
};

function bindTips(root) {
  root.querySelectorAll("[data-tip]").forEach((el) => {
    el.addEventListener("mouseenter", (e) => tip.show(e, el.dataset.tip));
    el.addEventListener("mousemove", (e) => tip.move(e));
    el.addEventListener("mouseleave", () => tip.hide());
  });
}

function bars(el, items, { value = fmt, onPick } = {}) {
  const max = Math.max(...items.map((i) => i.value), 1);
  el.innerHTML = `<div class="bars">${items.map((it, n) => `
    <div class="bar${onPick ? " clickable" : ""}" data-n="${n}" data-tip="${esc(it.tip || `${it.label}: ${value(it.value)}`)}">
      <span class="name">${esc(it.label)}</span>
      <span class="track"><span class="fill" style="width:${(it.value / max) * 82}%"></span><span class="num">${esc(value(it.value))}</span></span>
    </div>`).join("")}</div>`;
  if (onPick) el.querySelectorAll(".bar").forEach((b) => b.addEventListener("click", () => onPick(items[b.dataset.n])));
  bindTips(el);
}

function mixChart(el) {
  const keys = ["remote", "hybrid", "onsite"];
  const rows = S.ins.by_region.map((r) => {
    const mix = S.ins.workplace_by_region[r.region] || {};
    const total = keys.reduce((a, k) => a + (mix[k] || 0), 0) || 1;
    return { region: r.region, mix, total };
  });
  el.innerHTML = `<div class="legend">${keys.map((k, i) => `<span><i class="s${i + 1}"></i>${pretty(k)}</span>`).join("")}</div>
    <div class="bars">${rows.map((r) => `<div class="bar"><span class="name">${esc(label.region(r.region))}</span>
      <span class="track"><span class="stack">${keys.map((k, i) => {
        const v = r.mix[k] || 0;
        const pct = Math.round((v / r.total) * 100);
        return v ? `<span class="s${i + 1}" style="width:${(v / r.total) * 100}%" data-tip="${esc(`${label.region(r.region)} · ${pretty(k)}: ${fmt(v)} (${pct}%)`)}"></span>` : "";
      }).join("")}</span></span></div>`).join("")}</div>`;
  bindTips(el);
}

function daysChart(el, days = S.ins.posted_per_day) {
  if (!days.length) { el.textContent = "No dated postings."; return; }
  const trend = days[0].average != null;
  const W = trend ? Math.max(290, el.clientWidth) : 1000;
  const H = 180, padL = trend ? 54 : 40, padB = 22;
  const max = Math.max(1, ...days.map(d => Math.max(d.jobs, d.average || 0)));
  const step = (W - padL) / days.length, bw = Math.max(step - 2, 1);
  const y = (v) => (H - padB) - (v / max) * (H - padB - 8);
  const ticks = [...new Set([0, Math.round(max / 2), max])];
  const svg = [`<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Jobs posted per day">`];
  for (const t of ticks) svg.push(`<line class="gridline" x1="${padL}" x2="${W}" y1="${y(t)}" y2="${y(t)}"/><text class="axis" x="0" y="${y(t) + 4}">${fmt(t)}</text>`);
  days.forEach((d, i) => {
    const x = padL + i * step, top = y(d.jobs);
    const mean = trend ? ` · 7-day average ${d.average.toFixed(1)}` : "";
    svg.push(`<rect class="col" x="${x}" y="${top}" width="${bw}" height="${H - padB - top}" rx="2" data-tip="${esc(`${d.date}: ${fmt(d.jobs)} jobs${mean}`)}"/>`);
    if (i % (W < 420 ? 15 : 10) === 0) svg.push(`<text class="axis" x="${x}" y="${H - 6}">${d.date.slice(5)}</text>`);
  });
  if (trend) {
    const points = days.map((d, i) => `${padL + i * step + bw / 2},${y(d.average)}`).join(" ");
    svg.push(`<polyline fill="none" stroke="var(--series-2)" stroke-width="2.5" pointer-events="none" points="${points}"/>`);
  }
  svg.push("</svg>");
  el.innerHTML = `<div class="days">${svg.join("")}</div>`;
  bindTips(el);
}

function goJobs(state) {
  writeState({ ...hashToState(), q: "", region: "", country: "", wp: "", sen: "", skill: "", ...state });
  selectTab("jobs");
  apply();
}

function renderInsights() {
  const ins = S.ins, s = ins.summary;
  const tiles = [
    [s.total_jobs, "published listings"], [s.companies, "companies"], [s.countries, "countries"],
    [s.remote_jobs, "remote jobs"], [s.posted_last_7_days, "posted in the last 7 days"],
  ];
  $("tiles").innerHTML = tiles.map(([v, k]) => `<div class="tile"><div class="v">${fmt(v)}</div><div class="k">${k}</div></div>`).join("");

  bars($("c-role"), ins.by_category.map((r) => ({ label: label.role(r.category), value: r.jobs, key: r.category })),
    { onPick: (it) => goJobs({ role: it.key }) });
  mixChart($("c-mix"));
  bars($("c-skills"), ins.top_skills.slice(0, 20).map((r) => ({ label: r.skill, value: r.jobs })),
    { onPick: (it) => goJobs({ skill: it.label, role: ALL }) });
  bars($("c-country"), ins.by_country.slice(0, 15).map((r) => ({ label: label.country(r.country), value: r.jobs, key: r.country })),
    { onPick: (it) => goJobs({ country: it.key, role: ALL }) });
  bars($("c-remote"), ins.remote_by_country.slice(0, 12).map((r) => ({ label: label.country(r.country), value: r.jobs, key: r.country })),
    { onPick: (it) => goJobs({ country: it.key, wp: "remote", role: ALL }) });
  bars($("c-company"), ins.top_companies.slice(0, 15).map((r) => ({ label: r.company, value: r.jobs })),
    { onPick: (it) => goJobs({ q: it.label.toLowerCase(), role: ALL }) });
  daysChart($("c-days"));
  const sal = Object.entries(ins.median_usd_salary_by_category)
    .filter(([k]) => k !== "other")
    .sort((a, b) => b[1].median - a[1].median)
    .map(([k, v]) => ({ label: label.role(k), value: v.median, jobs: v.jobs }));
  bars($("c-salary"), sal, { value: (v) => `$${Math.round(v / 1000)}k` });
  bars($("c-seniority"), ins.by_seniority.map((r) => ({ label: pretty(r.seniority), value: r.jobs, key: r.seniority })),
    { onPick: (it) => goJobs({ sen: it.key }) });
  renderLifecycle();
}

// ---------------------------------------------------------------------------
// Job lifecycle (data/v2/lifecycle.json, from the lakehouse gold tables)
// ---------------------------------------------------------------------------
const pct = (share) => `${Math.round(share * 100)}%`;

// The file is optional: the section stays hidden when the build has none.
async function renderLifecycle() {
  let lc;
  try { lc = await getJSON("lifecycle.json"); } catch { return; }
  if (!lc.daily?.length) return;
  const all = lc.time_to_close?.all || {};
  const since = lc.daily[0].date, asOf = lc.as_of || lc.daily[lc.daily.length - 1].date;
  $("lc-note").textContent = `Each job is tracked from the day it first appears until it closes. Tracking since ${since}; `
    + `figures as of ${asOf}, computed on ${lc.source === "databricks" ? "Databricks" : "DuckDB"}.`;
  const tiles = [
    [fmt(lc.daily.reduce((a, d) => a + (d.opened || 0), 0)), "new postings seen"],
    [fmt(all.closed || 0), "closed so far"],
    [all.median_days == null ? "—" : `${all.median_days} days`, "median time open"],
    [all.open_after_7d == null ? "—" : pct(all.open_after_7d), "still open after 7 days"],
  ];
  $("lc-tiles").innerHTML = tiles.map(([v, k]) => `<div class="tile"><div class="v">${esc(v)}</div><div class="k">${k}</div></div>`).join("");
  lifecycleDays($("c-lc-days"), lc.daily);
  // Files exported before job categories existed only have the tech role families.
  timeToClose($("c-lc-ttc"), lc.time_to_close?.by_category || lc.time_to_close?.by_role || []);
  qualityCard($("c-lc-quality"), lc.quality);
  $("lifecycle").hidden = false;
}

function lifecycleDays(el, days) {
  const W = 1000, H = 180, padL = 52, padB = 22;
  const max = Math.max(...days.map((d) => Math.max(d.opened || 0, d.closed || 0)), 1);
  const step = (W - padL) / Math.max(days.length, 7), bw = Math.max(step / 2 - 2, 1);
  const y = (v) => (H - padB) - (v / max) * (H - padB - 8);
  const svg = [`<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="New postings and closures per day">`];
  for (const t of [0, Math.round(max / 2), max]) svg.push(`<line class="gridline" x1="${padL}" x2="${W}" y1="${y(t)}" y2="${y(t)}"/><text class="axis" x="0" y="${y(t) + 4}">${fmt(t)}</text>`);
  days.forEach((d, i) => {
    const x = padL + i * step;
    for (const [n, key, cls] of [[0, "opened", "col"], [1, "closed", "col closed"]]) {
      const top = y(d[key] || 0);
      svg.push(`<rect class="${cls}" x="${x + n * (bw + 2)}" y="${top}" width="${bw}" height="${H - padB - top}" rx="2" data-tip="${esc(`${d.date}: ${fmt(d[key] || 0)} ${key === "opened" ? "new postings" : "closed"}`)}"/>`);
    }
    if (days.length <= 14 || i % 7 === 0) svg.push(`<text class="axis" x="${x}" y="${H - 6}">${d.date.slice(5)}</text>`);
  });
  svg.push("</svg>");
  el.innerHTML = `<div class="legend"><span><i class="s1"></i>New postings</span><span><i class="s2"></i>Closed</span></div><div class="days">${svg.join("")}</div>`;
  bindTips(el);
}

function timeToClose(el, roles) {
  // Share of jobs closed within 30 days (Kaplan–Meier, so jobs still open count
  // too). Unlike the median, every role has it once jobs have been followed 30 days.
  const known = roles.filter((r) => r.open_after_30d != null)
    .map((r) => ({ ...r, closed30: 1 - r.open_after_30d }))
    .sort((a, b) => b.closed30 - a.closed30);
  if (known.length) {
    el.innerHTML = `<p class="lc-empty">Share of postings closed within 30 days of first being seen. Faster-closing roles fill (or are pulled) sooner.</p><div></div>`;
    bars(el.lastElementChild, known.map((r) => ({ label: label.role(r.value), value: r.closed30, row: r })),
      { value: pct });
    // Richer tooltips: job count and, where half have closed, the median.
    el.querySelectorAll(".bar").forEach((b, i) => {
      const r = known[i];
      const median = r.median_days == null ? "" : ` · median ${r.median_days} days open`;
      b.dataset.tip = `${label.role(r.value)}: ${pct(r.closed30)} closed within 30 days · ${fmt(r.jobs)} jobs tracked${median}`;
    });
    return;
  }
  // Until enough jobs have closed, the median is unknown: show what is being tracked.
  el.innerHTML = `<p class="lc-empty">Not enough jobs have closed yet to measure this. Medians appear once half of a role's tracked jobs have closed. Jobs tracked so far, by role:</p><div></div>`;
  bars(el.lastElementChild, roles.map((r) => ({ label: label.role(r.value), value: r.still_open || 0 })));
}

function qualityCard(el, q) {
  if (!q) { el.innerHTML = `<p class="lc-empty">No run recorded yet.</p>`; return; }
  const when = new Date(q.run_at).toLocaleString("en-US", { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" });
  const stats = [[`${fmt(q.sources_ok)} / ${fmt(q.sources)}`, "sources returned jobs"], [fmt(q.errors), "errors"], [fmt(q.warnings), "warnings"]];
  el.innerHTML = `<div class="lc-stats">${stats.map(([v, k]) => `<div><div class="v">${esc(v)}</div><div class="k">${k}</div></div>`).join("")}</div>
    <p class="lc-empty">Run of ${esc(when)} UTC. A source that fails or suddenly returns no jobs is flagged before the site is published.</p>`;
}

// ---------------------------------------------------------------------------
// Tabs and startup
// ---------------------------------------------------------------------------
// Store readable snapshots. Lookup indexes and [shard, offset] expire on rebuild.
const LIBRARY_KEY = "jobsindex.library.v1";
const DAY_MS = 86400000;
const sections = { saved: "Saved jobs", viewed: "Recently viewed", searches: "Recent searches" };
let section = "saved";
let library = { saved: [], viewed: [], searches: [], recording: true };
let bookmarks = new Map();

function recent(entries, days, limit, now = Date.now()) {
  return entries.filter(e => e.at > now - days * DAY_MS).slice(0, limit);
}

function pruneHistory() {
  library.viewed = recent(library.viewed, 90, 100);
  library.searches = recent(library.searches, 30, 20);
}

function storageWarning() {
  $("storage-warning").hidden = false;
}

function saveLibrary() {
  pruneHistory();
  try {
    localStorage.setItem(LIBRARY_KEY, JSON.stringify(library));
    $("storage-warning").hidden = true;
  } catch { storageWarning(); }
}

function readLibrary() {
  try {
    const data = JSON.parse(localStorage.getItem(LIBRARY_KEY) || "{}");
    const jobs = list => (list || []).filter(e => typeof e?.id === "string" && typeof e.url === "string");
    library = {
      saved: jobs(data.saved), viewed: jobs(data.viewed), recording: data.recording !== false,
      searches: (data.searches || []).filter(e => e?.state && typeof e.label === "string"),
    };
    const size = library.viewed.length + library.searches.length;
    pruneHistory();
    if (size !== library.viewed.length + library.searches.length) saveLibrary();
  } catch { storageWarning(); }
  bookmarks = new Map(library.saved.map(job => [job.id, job]));
}

function snapshot(row) {
  const { F, lk } = S;
  if (typeof row?.[F.id] !== "string") return null;
  return {
    id: row[F.id], title: cleanTitle(row[F.title]), url: safeLink(row[F.link]),
    company: lk.company[row[F.company]], place: lk.location[row[F.location]] || label.country(lk.country[row[F.country]]),
    workplace: pretty(lk.workplace[row[F.workplace]]), posted: row[F.posted],
    pay: money(row[F.salary_min], row[F.salary_max], lk.currency[row[F.currency]]),
    confirmed: S.meta.generated_at,
  };
}

function refreshSnapshots(rows) {
  if (!bookmarks.size && !library.viewed.length) return;
  const viewed = new Map(library.viewed.map(job => [job.id, job]));
  let changed = false;
  for (const row of rows) {
    const id = row[S.F.id];
    for (const job of [bookmarks.get(id), viewed.get(id)]) {
      if (job && job.confirmed < S.meta.generated_at) {
        Object.assign(job, snapshot(row));
        changed = true;
      }
    }
  }
  if (changed) saveLibrary();
}

function remember(list, item) {
  if (!library.recording || !item) return;
  library[list] = [{ ...item, at: Date.now() }, ...library[list].filter(e => e.id !== item.id)];
  saveLibrary();
}

function rememberSearch(st) {
  if (!library.recording || isDefault(st)) return;
  const parts = [st.q];
  for (const [key, id] of Object.entries(CONTROLS)) {
    if (!st[key] || key === "q" || (key === "role" && st.role === ALL)
        || (key === "sort" && st.sort === DEFAULT_SORT)) continue;
    parts.push($(id).selectedOptions?.[0]?.textContent || st[key]);
  }
  if (st.sal) parts.push("Salary shown");
  if (st.visa) parts.push("Visa sponsorship");
  remember("searches", { id: JSON.stringify(st), state: st, label: parts.filter(Boolean).join(" · ") });
}

function saveButton(id, title) {
  const saved = bookmarks.has(id);
  return `<button type="button" class="bookmark" data-save="${esc(id)}" aria-pressed="${saved}"
    aria-label="Save ${esc(title)}" title="${saved ? "Remove from saved jobs" : "Save job"}">
    <svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path d="M6 3h12a1 1 0 0 1 1 1v17l-7-5-7 5V4a1 1 0 0 1 1-1Z"/></svg></button>`;
}

function syncBookmarks() {
  $("saved-count").textContent = bookmarks.size ? ` (${fmt(bookmarks.size)})` : "";
  for (const btn of document.querySelectorAll("[data-save]")) {
    const saved = bookmarks.has(btn.dataset.save);
    btn.setAttribute("aria-pressed", String(saved));
    btn.title = saved ? "Remove from saved jobs" : "Save job";
  }
}

function toggleBookmark(job) {
  if (!job) return;
  if (bookmarks.has(job.id)) {
    bookmarks.delete(job.id);
    library.saved = library.saved.filter(e => e.id !== job.id);
  } else {
    const entry = { ...job, at: Date.now() };
    bookmarks.set(entry.id, entry);
    library.saved.unshift(entry);
  }
  saveLibrary();
  syncBookmarks();
}

function renderLibrary() {
  pruneHistory();
  const entries = library[section];
  $("record-history").checked = library.recording;
  for (const button of document.querySelectorAll("[data-section]")) {
    button.setAttribute("aria-pressed", String(button.dataset.section === section));
  }
  $("library-title").textContent = `${sections[section]} (${fmt(entries.length)})`;
  $("clear-list").hidden = !entries.length;
  const empty = {
    saved: "Use the bookmark on any job to save it here.",
    viewed: "Jobs you open and summaries you expand appear here for 90 days.",
    searches: "Completed searches appear here for 30 days.",
  };
  const date = value => new Date(value).toLocaleDateString("en-US", {dateStyle: "medium"});
  $("library-list").innerHTML = entries.map((e, i) => {
    const search = section === "searches";
    const title = search ? e.label : e.title;
    const heading = search ? `<button class="link" data-replay>${esc(title)}</button>`
      : `<a href="${esc(safeLink(e.url))}" target="_blank" rel="noopener nofollow">${esc(title)} ↗</a>`;
    const info = [e.company, e.place, e.workplace, e.pay, e.posted && "Posted " + e.posted].filter(Boolean);
    const when = {saved: "Saved", viewed: "Viewed", searches: "Searched"}[section];
    return `<li class="card library-item" data-entry="${i}">
      <div><h3>${heading}</h3>
      ${search ? "" : `<div class="line">${esc(info.join(" · "))}</div>`}
      <p class="src">${when} ${date(e.at)}${search ? "" : " · Last in index " + date(e.confirmed)}</p></div>
      ${section === "viewed" ? saveButton(e.id, title) : ""}
      <button class="link" data-remove aria-label="Remove ${esc(title)}">Remove</button></li>`;
  }).join("") || `<li class="card muted">${empty[section]}</li>`;
}

function bindLibrary() {
  readLibrary();
  syncBookmarks();
  window.addEventListener("storage", event => {
    if (event.key !== null && event.key !== LIBRARY_KEY) return;
    readLibrary();
    syncBookmarks();
    if (!$("tab-saved").hidden) renderLibrary();
  });
  $("record-history").onchange = e => {
    library.recording = e.target.checked;
    saveLibrary();
  };
  $("clear-list").onclick = () => {
    if (!confirm(`Remove all entries from ${sections[section]} on this device?`)) return;
    library[section] = [];
    if (section === "saved") bookmarks.clear();
    saveLibrary();
    syncBookmarks();
    renderLibrary();
  };
  $("tab-saved").addEventListener("click", e => {
    const tab = e.target.closest("[data-section]");
    if (tab) {
      section = tab.dataset.section;
      renderLibrary();
      return;
    }
    const item = e.target.closest("[data-entry]");
    if (!item) return;
    const index = Number(item.dataset.entry), entry = library[section][index];
    if (e.target.closest("[data-replay]")) {
      clearTimeout(searchTimer);
      searchTimer = null;
      writeState(entry.state);
      selectTab("jobs");
      apply();
      $("q").focus();
    } else if (e.target.closest("[data-remove]")) {
      if (section === "saved") toggleBookmark(entry);
      else {
        library[section].splice(index, 1);
        saveLibrary();
      }
      renderLibrary();
      const buttons = $("library-list").querySelectorAll("[data-remove]");
      (buttons[index] || buttons[index - 1] || document.querySelector("[data-section][aria-pressed=true]")).focus();
    } else if (e.target.closest("[data-save]")) toggleBookmark(entry);
    else if (e.target.closest("a")) {
      remember("viewed", entry);
      if (section === "viewed") renderLibrary();
    }
  });
}

function selectTab(name, targetJob) {
  const cv = $("tab-cv");
  if (name === "cv") cvCheck.open(targetJob);
  else if (!cv.hidden) cvCheck.clear();
  cv.hidden = name !== "cv";
  document.querySelectorAll(".tabs button").forEach((b) => b.setAttribute("aria-selected", String(b.dataset.tab === name)));
  $("tab-jobs").hidden = name !== "jobs";
  $("tab-saved").hidden = name !== "saved";
  if (name === "saved") renderLibrary();
  $("tab-insights").hidden = name !== "insights";
  $("tab-blog").hidden = name !== "blog";
  $("tab-about").hidden = name !== "about";
  // The footer (last update, browse link, disclaimer) is about the job list.
  $("jobs-foot").hidden = name !== "jobs";
  if (name === "jobs" && searchTimer) apply();
  if (name === "insights" && !$("tiles").childElementCount) renderInsights();
  if (name === "about" && !$("about-tiles").childElementCount) renderAbout();
}

// The other tabs have their own links (#saved, #insights, #blog, #about) so they can
// be shared on their own; the Jobs tab's hash holds the filters.
const TAB_HASHES = { "#cv": "cv", "#saved": "saved", "#insights": "insights", "#blog": "blog", "#about": "about" };
const tabFromHash = () => TAB_HASHES[location.hash] || "";

function renderAbout() {
  const s = S.ins.summary;
  const updated = new Date(S.meta.generated_at).toLocaleDateString("en-US", { dateStyle: "medium", timeZone: "UTC" });
  const tiles = [
    ...(s.live_jobs ? [[fmt(s.live_jobs), "distinct links collected"]] : []),
    [fmt(s.total_jobs), "published listings"],
    ...(s.undated_jobs != null ? [[fmt(s.undated_jobs), "without a posting date"]] : []),
    ...(s.links_checked != null ? [[fmt(s.links_checked), "links checked this run"]] : []),
    ...(s.stale_boards != null ? [[fmt(s.stale_boards), "boards using cached listings"]] : []),
    [fmt(s.companies), "companies"], [fmt(s.countries), "countries"],
    [fmt((S.lk.source || []).length), "sources"], [updated, "last update"],
  ];
  $("about-tiles").innerHTML = tiles.map(([v, k]) => `<div class="tile"><div class="v">${esc(v)}</div><div class="k">${k}</div></div>`).join("");
  const linkedin = S.cfg.linkedin_url;
  const links = [
    linkedin ? `<a class="pill" href="${esc(linkedin)}" target="_blank" rel="noopener">${LINKEDIN_ICON} LinkedIn</a>` : "",
    S.cfg.whatsapp_number ? `<a class="pill wa" href="${esc(waLink("Hi Pedro! I saw how your jobs index is built and would like to talk."))}" target="_blank" rel="noopener">WhatsApp</a>` : "",
  ].join("");
  $("about-links").innerHTML = links;
  $("about-contact").hidden = !links;
}

function setFiltersOpen(open) {
  $("filters").classList.toggle("open", open);
  $("filters-toggle").setAttribute("aria-expanded", String(open));
  $("filter-row").hidden = !open;
}

function bindTheme() {
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  const button = $("theme");
  const sync = () => {
    const dark = (document.documentElement.dataset.theme || (system.matches ? "dark" : "light")) === "dark";
    button.setAttribute("aria-pressed", String(dark));
    button.title = dark ? "Switch to light mode" : "Switch to dark mode";
  };
  button.addEventListener("click", () => {
    const next = button.getAttribute("aria-pressed") === "true" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("jobsindex.theme", next); } catch { /* Session only. */ }
    sync();
  });
  system.addEventListener("change", sync);
  sync();
}

async function copyPosting(button) {
  const label = button.querySelector("span");
  try {
    await navigator.clipboard.writeText(button.dataset.copy);
    label.textContent = "Copied!";
  } catch {
    window.prompt("Copy the original posting link", button.dataset.copy);
  }
  setTimeout(() => { label.textContent = "Copy link"; }, 2000);
}

async function main() {
  if (typeof window === "undefined") return;
  if (typeof Worker === "function" && typeof DecompressionStream === "function" && document.currentScript) {
    const script = new URL(document.currentScript.src);
    workerURL = new URL("search-worker.js" + script.search, script).href;
  }
  bindTheme();
  bindLibrary();
  let ready = false;
  $("filters").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!ready) return;
    // Pressing Enter after the debounce should not restart an active download.
    if ($("search-progress").hidden || S.pending?.signal.aborted || S.searchKey !== JSON.stringify(readState())) apply();
    $("list-title").scrollIntoView({ block: "nearest" });
  });
  const startTab = tabFromHash();
  const cfg = fetch("config.json", { cache: "no-cache" }).then((r) => (r.ok ? r.json() : {})).catch(() => ({}));
  const latest = getJSON("latest.json").catch(() => ({ rows: [] }));
  [S.meta, S.ins, S.cfg] = await Promise.all([getJSON("meta.json"), getJSON("insights.json"), cfg]);
  if (hasContact()) Object.assign($("contact"), { innerHTML: contactHTML(), hidden: false });
  S.meta.fields.forEach((f, i) => { S.F[f.name] = i; });
  const recent = await latest;
  const version = S.meta.run_id || S.meta.generated_at;
  const compatible = !recent.version || recent.version === version;
  S.lk = (compatible && recent.labels) || await getJSON("lookups.json");
  const preview = compatible ? recent.rows : [];
  if (preview.length) { S.latest = preview; S.partial = true; }
  $("preview-note").textContent = `Newest ${fmt(S.latest.length)} of ${fmt(S.meta.total_jobs)} jobs · search or filter to see them all`;
  const s = S.ins.summary;
  const updated = new Date(S.meta.generated_at).toLocaleString("en-US", { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" });
  const counts = s.live_jobs
    ? `${fmt(s.live_jobs)} distinct links collected · ${fmt(s.total_jobs)} published listings`
    : `${fmt(s.total_jobs)} published listings`;
  $("tagline").textContent = `${counts} · ${fmt(s.companies)} companies · ${fmt(s.countries)} countries`;
  $("updated").textContent = `Updated ${updated} UTC.`;

  buildControls();
  cvCheck.bind();
  ready = true;
  if (!location.hash && savedFilters()) history.replaceState(null, "", `#${savedFilters()}`);
  const initial = hashToState();
  if ($("q").value) initial.q = $("q").value;
  writeState(initial);

  $("q").addEventListener("input", () => {
    clearTimeout(searchTimer);
    S.pending?.abort();
    searchTimer = setTimeout(() => { if (!$("tab-jobs").hidden) apply(); }, 200);
  });
  $("f-skill").addEventListener("change", apply);
  for (const id of ["f-role", "f-region", "f-country", "f-workplace", "f-seniority", "f-posted", "f-sort", "f-salary", "f-visa"]) {
    $(id).addEventListener("change", apply);
  }
  $("reset").addEventListener("click", () => {
    S.wantAll = false;
    writeState({ q: "", role: ALL, region: "", country: "", wp: "", sen: "", posted: "", skill: "", sort: DEFAULT_SORT, sal: false, visa: false });
    setFiltersOpen(false);
    apply();
  });
  $("more").addEventListener("click", async () => {
    if (S.partial && S.shown >= S.filtered.length) { S.wantAll = true; apply(); }
    else if (S.shown >= S.filtered.length && S.matches > S.shown) apply(null, S.shown + PAGE);
    else {
      const request = S.pending;
      $("more").hidden = true;
      try {
        await loadCards(S.filtered.slice(S.shown, S.shown + PAGE), request.signal);
        if (!request.signal.aborted) renderMore();
      } catch {
        if (!request.signal.aborted) apply(null, S.shown + PAGE);
      }
    }
  });
  $("filters-toggle").addEventListener("click", (e) => {
    setFiltersOpen(e.currentTarget.getAttribute("aria-expanded") !== "true");
  });
  $("market").addEventListener("toggle", () => { if ($("market").open) renderMarket(S.market); });
  $("ji-toggle").addEventListener("click", (e) => {
    const open = e.currentTarget.getAttribute("aria-expanded") !== "true";
    e.currentTarget.setAttribute("aria-expanded", String(open));
    renderJobInsights(S.tally);
  });
  $("tab-jobs").addEventListener("click", (e) => {
    const check = e.target.closest("[data-cv]");
    if (check) {
      selectTab("cv", rowById(check.dataset.cv));
      history.replaceState(null, "", "#cv");
      $("cv-scope").focus({preventScroll: true});
      window.scrollTo(0, 0);
      return;
    }
    const save = e.target.closest("[data-save]");
    if (save) { toggleBookmark(snapshot(rowById(save.dataset.save))); return; }
    const copy = e.target.closest("[data-copy]");
    if (copy) { copyPosting(copy); return; }
    const chip = e.target.closest("[data-skill]");
    if (chip) { $("f-skill").value = chip.dataset.skill; apply(); return; }
    const sum = e.target.closest("[data-sum]");
    const job = e.target.closest(".job");
    const id = job?.dataset.id || (e.target.closest("#side-job") && sideId);
    if (!id) return;
    if (e.target.closest("a") || (sum && sum.getAttribute("aria-expanded") !== "true")
        || (!sum && job && WIDE.matches)) remember("viewed", snapshot(rowById(id)));
    if (sum) toggleSummary(sum);
    else if (job) showSide(id);
  });
  document.querySelectorAll(".tabs button").forEach((b) => b.addEventListener("click", () => {
    selectTab(b.dataset.tab);
    if (b.dataset.tab !== "jobs") history.replaceState(null, "", `#${b.dataset.tab}`);
    else if (tabFromHash()) stateToHash(readState());
  }));
  // Hovering or focusing a job shows it in the side panel (short delay so
  // moving the mouse across the list does not flicker).
  // Only real pointer movement counts: when the page scrolls under a still
  // mouse, browsers fire hover events too, which made the panel jump.
  let hoverTimer;
  let lastX = -1, lastY = -1;
  const pick = (job) => {
    if (!job) return;
    clearTimeout(hoverTimer);
    hoverTimer = setTimeout(() => showSide(job.dataset.id), 120);
  };
  $("results").addEventListener("mousemove", (e) => {
    if (e.clientX === lastX && e.clientY === lastY) return;
    lastX = e.clientX; lastY = e.clientY;
    pick(e.target.closest(".job"));
  });
  $("results").addEventListener("focusin", (e) => pick(e.target.closest(".job")));
  WIDE.addEventListener("change", syncLayout);
  document.body.classList.toggle("wide", WIDE.matches);

  // Pasted or edited links (#country=BR&skill=python) apply without a reload.
  window.addEventListener("hashchange", () => {
    if (tabFromHash()) { selectTab(tabFromHash()); return; }
    clearTimeout(searchTimer);
    searchTimer = null;
    writeState(hashToState()); selectTab("jobs"); apply();
  });

  if (startTab) selectTab(startTab);
  await apply();
  // apply() rewrites the hash from the filters; keep the shared tab link.
  if (startTab) history.replaceState(null, "", `#${startTab}`);
}

main().catch((err) => {
  console.error(err);
  $("tagline").textContent = "Could not load the jobs data. Please try again later.";
  $("count").textContent = "";
});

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
  matches: 0, pending: null, tally: null,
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
async function searchParts(st, limit, signal) {
  const keys = new Set(shardsFor(st.role));
  const parts = S.meta.shards.filter((part) => keys.has(part.key));
  const test = compile(st), compare = compareRows(st), levels = titleLevels(st.q), count = jobCounter(st, levels);
  let kept = Array.from({ length: levels.length + 1 }, () => []), matches = 0;
  for (let i = 0; i < parts.length; i += 2) {
    const batch = await Promise.all(parts.slice(i, i + 2).map((part) => loadPart(part, signal)));
    if (signal.aborted) return;
    for (const group of batch) {
      const found = group.filter(test);
      matches += found.length;
      const byLevel = kept.map(() => []);
      for (const row of found) {
        const level = titleLevel(row, levels);
        count.add(row, level);
        byLevel[st.sort === DEFAULT_SORT ? level : 0].push(row);
      }
      kept = kept.map((rows, i) => (byLevel[i].length ? rows.concat(byLevel[i]).sort(compare).slice(0, limit) : rows));
    }
    $("count").textContent = "Searching jobs… " + Math.round(Math.min(i + 2, parts.length) / parts.length * 100) + "%";
  }
  return { rows: kept.flat().slice(0, limit), matches, tally: count.result() };
}

// What the matching jobs have in common, counted before the rows are cut to the
// first pages. The skill being filtered on is left out: every match has it.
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

// Number of filters in use, shown on the narrow-screen "Filters" button.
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
    option(ALL, `All jobs (${fmt(meta.total_jobs)})`),
    option(TECH, `All tech jobs (${fmt(techCount)})`),
    ...byName.map((s) => option(s.key, `${s.label} (${fmt(s.count)})`)),
  );

  const regionCounts = Object.fromEntries(S.ins.by_region.map((r) => [r.region, r.jobs]));
  fillSelect("f-region", "Anywhere", lk.region.slice(1).map((r) => [r, `${label.region(r)} (${fmt(regionCounts[r] || 0)})`]));
  fillSelect("f-country", "Any country", lk.country.slice(1)
    .map((c) => [c, label.country(c)])
    .sort((a, b) => a[1].localeCompare(b[1])));
  fillSelect("f-workplace", "Any", lk.workplace.slice(1).map((w) => [w, pretty(w)]));
  fillSelect("f-seniority", "Any", lk.seniority.slice(1).map((s) => [s, pretty(s)]));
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

async function apply(event, keepShown = 0) {
  S.pending?.abort();
  const request = new AbortController();
  S.pending = request;
  const st = readState();
  stateToHash(st);
  saveFilters(st);
  const active = activeFilters(st);
  $("filters-toggle").textContent = active ? `Filters (${active})` : "Filters";
  $("ji-panel").setAttribute("aria-busy", "true");
  if (isDefault(st) && !S.wantAll) renderJobInsights(null);
  if (!keepShown && S.latest.length && (S.partial || (isDefault(st) && !S.wantAll))) {
    const compare = compareRows(st), levels = st.sort === DEFAULT_SORT ? titleLevels(st.q) : [];
    const preview = S.latest.filter(compile(st))
      .sort((a, b) => titleLevel(a, levels) - titleLevel(b, levels) || compare(a, b));
    S.partial = true;
    render(st, preview, preview.length);
    if (isDefault(st) && !S.wantAll) return;
  }
  const previous = keepShown || (S.partial ? S.shown : 0);
  $("more").hidden = true;
  $("count").textContent = "Searching jobs…";
  try {
    const result = await searchParts(st, previous + 500, request.signal);
    if (request.signal.aborted) return;
    S.partial = false;
    render(st, result.rows, result.matches, previous);
    renderJobInsights(result.tally);
  } catch (err) {
    if (request.signal.aborted) return;
    request.abort();
    renderJobInsights(null);
    console.error(err);
    const retry = document.createElement("button");
    retry.type = "button";
    retry.textContent = "Retry";
    retry.onclick = () => apply(null, keepShown);
    $("count").replaceChildren("Could not load all jobs. ", retry);
  }
}

function render(st, out, matches, keepShown = 0) {
  const F = S.F;
  S.matches = matches;
  S.filtered = out;
  S.shown = 0;
  $("results").replaceChildren();
  if (!S.partial) $("count").textContent = `${fmt(matches)} job${matches === 1 ? "" : "s"}`;
  else if (isDefault(st) && !S.wantAll) $("count").textContent = `Newest ${fmt(out.length)} of ${fmt(S.meta.total_jobs)} jobs · search or filter to see them all`;
  else $("count").textContent = `${fmt(out.length)} of the newest ${fmt(S.latest.length)} jobs · loading more…`;
  renderMore();
  while (S.shown < Math.min(keepShown, out.length)) renderMore();
  if (!out.length) {
    sideId = "";
    $("side-job").innerHTML = `<p class="muted">No job selected.</p>`;
  } else if (!out.some((r) => r[F.id] === sideId)) {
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

function jobHTML(row) {
  const F = S.F, lk = S.lk;
  const skills = row[F.skills].slice(0, 8).map((s) => lk.skills[s]);
  const wp = lk.workplace[row[F.workplace]];
  const sen = lk.seniority[row[F.seniority]];
  const emp = lk.employment_type[row[F.employment_type]], country = $("f-country").value;
  const years = row[F.min_years];
  const pay = money(row[F.salary_min], row[F.salary_max], lk.currency[row[F.currency]]);
  const place = lk.location[row[F.location]] || label.country(lk.country[row[F.country]]) || "Location not stated";
  const day = row[F.posted] || row[F.first_seen];

  const tags = [
    wp && `<span class="chip tag">${esc(pretty(wp))}</span>`,
    sen && `<span class="chip tag">${esc(pretty(sen))}</span>`,
    emp && emp !== "full_time" && `<span class="chip tag">${esc(pretty(emp))}</span>`,
    row[F.visa] === VISA_OFFERED ? `<span class="chip tag">Visa offered</span>` : "",
    country && lk.country[row[F.country]] !== country && `<span class="chip tag">Open to ${esc(label.country(country))}</span>`,
  ].filter(Boolean).join("");

  const id = row[F.id];
  const summary = row[F.has_summary]
    ? `<button type="button" class="link sum-btn" data-sum="${esc(id)}" aria-expanded="false">Summary ▾</button><div class="sum" id="sum-${esc(id)}" hidden></div>`
    : "";

  return `<li class="job" data-id="${esc(id)}">
    <h2><a href="${esc(safeLink(row[F.link]))}" target="_blank" rel="noopener nofollow">${esc(cleanTitle(row[F.title]))}</a></h2>
    <div class="line"><b>${esc(lk.company[row[F.company]] || "Unknown company")}</b><span>${esc(place)}</span>
      ${day ? `<span>${esc(row[F.posted] ? "Posted " : "Seen ")}${esc(ago(day))}</span>` : ""}
      ${years ? `<span>${esc(years)}+ yrs</span>` : ""}${pay ? `<span>${esc(pay)}</span>` : ""}</div>
    <p class="src">${esc(trustLine(row))}</p>
    <div class="chips">${tags}${skills.map((s) => `<button type="button" class="chip" data-skill="${esc(s)}">${esc(s)}</button>`).join("")}</div>
    ${summary}
  </li>`;
}

function renderMore() {
  const next = S.filtered.slice(S.shown, S.shown + PAGE);
  S.shown += next.length;
  if (!S.filtered.length) {
    $("results").innerHTML = `<li class="empty">No jobs match these filters. Try removing one.</li>`;
  } else {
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

function summaryHTML(sum, row) {
  if (!sum) {
    return `<p class="muted">No summary available for this job.</p>
      <p class="sum-actions"><a href="${esc(safeLink(row[S.F.link]))}" target="_blank" rel="noopener nofollow">Read the full posting ↗</a></p>`;
  }
  const list = (title, items) => (items && items.length
    ? `<h3>${title}</h3><ul>${items.map((i) => `<li>${esc(i)}</li>`).join("")}</ul>` : "");
  return `${sum.o ? `<p>${esc(sum.o)}</p>` : ""}
    ${list("What you'll do", sum.d)}${list("What they ask for", sum.r)}
    <p class="sum-actions"><a href="${esc(safeLink(row[S.F.link]))}" target="_blank" rel="noopener nofollow">Read the full posting ↗</a></p>`;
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
const WIDE = window.matchMedia("(min-width: 960px) and (hover: hover)");
let sideId = "";

function rowById(id) {
  return S.filtered.find((r) => r[S.F.id] === id);
}

async function showSide(id) {
  if (!WIDE.matches || !id || id === sideId) return;
  sideId = id;
  const row = rowById(id);
  if (!row) return;
  const F = S.F, lk = S.lk;
  document.querySelectorAll(".job.active").forEach((el) => el.classList.remove("active"));
  document.querySelector(`.job[data-id="${CSS.escape(id)}"]`)?.classList.add("active");

  const head = `<h2>${esc(cleanTitle(row[F.title]))}</h2>
    <p class="side-meta">${esc(lk.company[row[F.company]] || "")}${lk.location[row[F.location]] ? ` · ${esc(lk.location[row[F.location]])}` : ""}</p>`;
  const box = $("side-job");
  box.innerHTML = `${head}<div class="sum">${row[F.has_summary] ? `<p class="muted">Loading…</p>` : summaryHTML(null, row)}</div>`;
  if (!row[F.has_summary]) return;
  try {
    const sum = await loadDetails(id);
    if (sideId === id) box.innerHTML = `${head}<div class="sum">${summaryHTML(sum, row)}</div>`;
  } catch (err) {
    console.error(err);
    if (sideId === id) box.querySelector(".sum").innerHTML = `<p class="muted">Could not load the summary.</p>`;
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

function daysChart(el) {
  const days = S.ins.posted_per_day;
  if (!days.length) { el.textContent = "No dated postings."; return; }
  const W = 1000, H = 180, padL = 40, padB = 22, max = Math.max(...days.map((d) => d.jobs));
  const step = (W - padL) / days.length, bw = Math.max(step - 2, 1);
  const y = (v) => (H - padB) - (v / max) * (H - padB - 8);
  const ticks = [0, Math.round(max / 2), max];
  const svg = [`<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Jobs posted per day">`];
  for (const t of ticks) svg.push(`<line class="gridline" x1="${padL}" x2="${W}" y1="${y(t)}" y2="${y(t)}"/><text class="axis" x="0" y="${y(t) + 4}">${fmt(t)}</text>`);
  days.forEach((d, i) => {
    const x = padL + i * step, top = y(d.jobs);
    svg.push(`<rect class="col" x="${x}" y="${top}" width="${bw}" height="${H - padB - top}" rx="2" data-tip="${esc(`${d.date}: ${fmt(d.jobs)} jobs`)}"/>`);
    if (i % 10 === 0) svg.push(`<text class="axis" x="${x}" y="${H - 6}">${d.date.slice(5)}</text>`);
  });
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
function selectTab(name) {
  document.querySelectorAll(".tabs button").forEach((b) => b.setAttribute("aria-selected", String(b.dataset.tab === name)));
  $("tab-jobs").hidden = name !== "jobs";
  $("tab-insights").hidden = name !== "insights";
  $("tab-blog").hidden = name !== "blog";
  $("tab-about").hidden = name !== "about";
  // The footer (last update, browse link, disclaimer) is about the job list.
  $("jobs-foot").hidden = name !== "jobs";
  if (name === "insights" && !$("tiles").childElementCount) renderInsights();
  if (name === "about" && !$("about-tiles").childElementCount) renderAbout();
}

// The other tabs have their own links (#insights, #blog, #about) so they can
// be shared on their own; the Jobs tab's hash holds the filters.
const TAB_HASHES = { "#insights": "insights", "#blog": "blog", "#about": "about" };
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

function debounce(fn, ms) {
  let t;
  return (...args) => { clearTimeout(t); t = setTimeout(() => fn(...args), ms); };
}

async function main() {
  const startTab = tabFromHash();
  const cfg = fetch("config.json", { cache: "no-cache" }).then((r) => (r.ok ? r.json() : {})).catch(() => ({}));
  const latest = getJSON("latest.json").catch(() => ({ rows: [] }));
  [S.meta, S.lk, S.ins, S.cfg] = await Promise.all([getJSON("meta.json"), getJSON("lookups.json"), getJSON("insights.json"), cfg]);
  if (hasContact()) Object.assign($("contact"), { innerHTML: contactHTML(), hidden: false });
  S.meta.fields.forEach((f, i) => { S.F[f.name] = i; });
  const preview = (await latest).rows;
  if (preview.length) { S.latest = preview; S.partial = true; }
  const s = S.ins.summary;
  const updated = new Date(S.meta.generated_at).toLocaleString("en-US", { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" });
  const counts = s.live_jobs
    ? `${fmt(s.live_jobs)} distinct links collected · ${fmt(s.total_jobs)} published listings`
    : `${fmt(s.total_jobs)} published listings`;
  $("tagline").textContent = `${counts} · ${fmt(s.companies)} companies · ${fmt(s.countries)} countries`;
  $("updated").textContent = `Updated ${updated} UTC.`;

  buildControls();
  if (!location.hash && savedFilters()) history.replaceState(null, "", `#${savedFilters()}`);
  writeState(hashToState());

  const run = debounce(apply, 200);
  $("q").addEventListener("input", run);
  $("f-skill").addEventListener("change", apply);
  for (const id of ["f-role", "f-region", "f-country", "f-workplace", "f-seniority", "f-posted", "f-sort", "f-salary", "f-visa"]) {
    $(id).addEventListener("change", apply);
  }
  $("reset").addEventListener("click", () => { writeState({ q: "", role: ALL, region: "", country: "", wp: "", sen: "", posted: "", skill: "", sort: DEFAULT_SORT, sal: false, visa: false }); apply(); });
  $("more").addEventListener("click", () => {
    if (S.partial && S.shown >= S.filtered.length) { S.wantAll = true; apply(); }
    else if (S.shown >= S.filtered.length && S.matches > S.shown) apply(null, S.shown + PAGE);
    else renderMore();
  });
  $("filters-toggle").addEventListener("click", (e) => {
    const open = $("filters").classList.toggle("open");
    e.currentTarget.setAttribute("aria-expanded", String(open));
  });
  $("ji-toggle").addEventListener("click", (e) => {
    const open = e.currentTarget.getAttribute("aria-expanded") !== "true";
    e.currentTarget.setAttribute("aria-expanded", String(open));
    renderJobInsights(S.tally);
  });
  $("results").addEventListener("click", (e) => {
    const chip = e.target.closest("[data-skill]");
    if (chip) { $("f-skill").value = chip.dataset.skill; apply(); return; }
    const sum = e.target.closest("[data-sum]");
    if (sum) toggleSummary(sum);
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

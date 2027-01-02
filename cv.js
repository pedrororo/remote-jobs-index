"use strict";

// Shared by the page and a dedicated, short-lived search worker. The page
// converts CV text to lookup IDs. Only these IDs are used during matching.
const cvCheck = (() => {
  const LIMIT = 20;
  // The export carries the same aliases used when tagging postings. Older
  // browsers do not understand Python's case-sensitive (?-i:...) groups.
  function matchesAlias(pattern, source) {
    try {
      const scoped = pattern.includes("(?-i:");
      const expression = scoped ? pattern.replaceAll("(?-i:", "(?:") : pattern;
      return new RegExp(expression, scoped ? "" : "i").test(source);
    } catch {
      return false; // A Python-only expression must not break the other skills.
    }
  }

  function detect(text, names, aliases = {}) {
    const source = text.replace(/\s+/g, " ");
    const found = [];
    names.forEach((name, id) => {
      if (!name) return;
      const patterns = aliases[name] || [];
      if (patterns.some(pattern => matchesAlias(pattern, source))) {
        found.push(id);
        return;
      }
      // Recognize literal names even if the taxonomy lists only variants.
      const term = fold(name);
      if (term === "go") {
        if (/\b(?:Go|GO|[Gg]olang)\b|(?:^|[,;:|])\s*go\s*(?=$|[,;|])/m.test(text)) found.push(id);
        return;
      }
      const literal = term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const re = new RegExp("(^|[^\\p{L}\\p{N}+#])" + literal + "(?![\\p{L}\\p{N}+#])", "iu");
      if (re.test(source)) found.push(id);
    });
    return found;
  }

  function groups(row) {
    const required = [...new Set(row[S.F.skills])];
    const preferred = [...new Set(row[S.F.preferred_skills])].filter(id => !required.includes(id));
    return {required, preferred};
  }

  function rank(row, known, missing) {
    const {required, preferred} = groups(row);
    const n = required.filter(id => known.has(id)).length;
    const p = preferred.filter(id => known.has(id)).length;
    if (!n && !p) return 0;
    for (const id of required) if (!known.has(id)) missing[id]++;
    // Reward both breadth and coverage, with less weight for optional skills.
    return 2 * n + 2 * n / (required.length || 1) + p * 0.5;
  }

  async function scan(st, ids, signal, read, progress) {
    const keys = new Set(shardsFor(st.role));
    const parts = S.meta.shards.filter(part => keys.has(part.key));
    const known = new Set(ids), missing = new Uint32Array(S.lk.skills.length);
    const newest = compareRows({sort: "new"});
    let best = [], matches = 0, checked = 0;
    for (let i = 0; i < parts.length; i++) {
      const rows = await read(parts[i]);
      signal.throwIfAborted();
      checked += rows.length;
      for (const row of rows) {
        const score = rank(row, known, missing);
        if (!score) continue;
        matches++;
        best.push({row, score});
      }
      best.sort((a,b) => b.score - a.score || newest(a.row,b.row));
      best.length = Math.min(best.length, LIMIT);
      progress(Math.round((i + 1) * 100 / parts.length));
    }
    return {rows: best.map(entry => entry.row), checked, matches, missing};
  }

  async function find(st, skills, signal, progress) {
    await fullLookups();
    signal.throwIfAborted();
    if (workerURL && S.meta.search?.format === 1) {
      let worker;
      try {
        worker = new Worker(workerURL);
        const result = await new Promise((resolve, reject) => {
          signal.addEventListener("abort", () => reject(signal.reason), {once: true});
          worker.onerror = worker.onmessageerror = () => reject(Error("CV search unavailable"));
          worker.onmessage = ({data}) => {
            if (data.error) reject(Error(data.error));
            else if (data.result) resolve(data.result);
            else progress(data.percent);
          };
          worker.postMessage({init: {meta: S.meta, lk: S.lk, F: S.F}});
          worker.postMessage({cv: {st, skills}});
        });
        await loadCards(result.rows, signal);
        return result;
      } catch {
        signal.throwIfAborted();
        // Use original job files if the compact search index is unavailable.
      } finally {
        worker?.terminate();
      }
    }
    const test = compile(st);
    return scan(st, skills, signal, async part => (await loadPart(part, signal)).filter(test), progress);
  }

  async function extract(file, signal) {
    if (file.size > 5 * 1024 * 1024) throw Error("Choose a PDF under 5 MB or paste the text.");
    if (!/\.pdf$/i.test(file.name) && file.type !== "application/pdf") throw Error("Choose a PDF or paste text.");
    const pdf = await import("./vendor/pdfjs-6.5.438/pdf.min.mjs");
    pdf.GlobalWorkerOptions.workerSrc = new URL("./vendor/pdfjs-6.5.438/pdf.worker.min.mjs", document.baseURI).href;
    const data = await file.arrayBuffer();
    signal.throwIfAborted();
    const task = pdf.getDocument({data, isEvalSupported: false, useWasm: false, disableFontFace: true});
    const stop = () => task.destroy();
    signal.addEventListener("abort", stop, {once: true});
    try {
      const doc = await task.promise;
      if (doc.numPages > 20) throw Error("Choose a PDF with up to 20 pages or paste text.");
      let text = "";
      for (let n = 1; n <= doc.numPages; n++) {
        signal.throwIfAborted();
        const page = await doc.getPage(n);
        const content = await page.getTextContent();
        text += content.items.map(item => item.str).join(" ") + "\n";
        page.cleanup();
        if (text.length > 100000) throw Error("Paste a shorter excerpt of your CV.");
      }
      if (!text.trim()) throw Error("No readable text found. For scanned PDFs, paste text instead.");
      return text.trim();
    } finally {
      signal.removeEventListener("abort", stop);
      if (!signal.aborted) await task.destroy();
    }
  }

  const titles = {python:"Python", java:"Java", tableau:"Tableau", git:"Git",
    airflow:"Airflow", docker:"Docker", javascript:"JavaScript", typescript:"TypeScript",
    "node.js":"Node.js", "power bi":"Power BI", excel:"Excel", ".net":".NET", "ci/cd":"CI/CD"};
  function skillName(id) {
    const skill = S.lk.skills[id];
    return esc(titles[skill] || (skill.length <= 3 ? skill.toUpperCase() : pretty(skill)));
  }
  const list = ids => ids.map(skillName).join(", ");
  function posting(row, known, expand) {
    const j = jobInfo(row);
    const {required, preferred} = groups(row);
    const breakdown = (label, ids) => {
      if (!ids.length) return '<p><b>' + label + '</b> · No skills tagged</p>';
      const seen = ids.filter(id => known.has(id)), other = ids.filter(id => !known.has(id));
      return `<p><b>${label} · ${seen.length} of ${ids.length} mentioned</b></p>
        ${seen.length ? `<p class="cv-found">In CV · ${list(seen)}</p>` : ""}
        ${other.length ? `<p>Not mentioned · ${list(other)}</p>` : ""}`;
    };
    const all = required.concat(preferred);
    const count = all.filter(id => known.has(id)).length;
    return `<article class="card">
      <h3><a href="${j.url}" target="_blank" rel="noopener noreferrer">${j.title} ↗</a></h3>
      <p class="cv-meta">${j.company} · ${j.place}</p>
      ${all.length ? `<details ${expand ? "open" : ""}>
        <summary>${count} of ${all.length} tagged skills mentioned</summary>
        ${breakdown("Required", required)}${breakdown("Preferred", preferred)}
      </details>` : "<p>No skills tagged for this job. Check the original posting.</p>"}
    </article>`;
  }

  function results({rows, checked, matches, missing}, ids) {
    const known = new Set(ids);
    const gaps = Array.from(missing, (n, id) => ({n, id})).filter(item => item.n)
      .sort((a, b) => b.n - a.n).slice(0, 6);
    $("cv-status").textContent = matches
      ? `${fmt(matches)} of ${fmt(checked)} jobs share at least one skill. Showing the top ${rows.length}.`
      : checked ? "No jobs shared a tagged skill. Try a wider search or compare with one posting."
        : "No jobs match these filters. Try removing a filter or resetting them.";
    $("cv-results").innerHTML = (gaps.length ? `<section class="card">
      <h3>Frequently requested skills not mentioned</h3>
      <p class="muted">Required in jobs that share a skill with your CV. Add examples only for skills you’ve used.</p>
      <div class="chips">${gaps.map(({id,n}) => `<span class="chip">${skillName(id)} · ${fmt(n)}</span>`).join("")}</div>
      </section>` : "") + (rows.length ? `<h2>Matching jobs</h2>
      <p class="muted">Ranked by required skills mentioned and the share covered, with extra credit for preferred skills.</p>
      ${rows.map((row,i) => posting(row, known, i === 0)).join("")}` : "");
  }

  // Copy Jobs controls on entry. Keep edits local to this view, out of the
  // Jobs URL, saved preferences and search history. Ranking stays skill-based.
  const filterKeys = ["q", "role", "region", "country", "wp", "sen", "posted", "skill"];
  const flags = ["sal", "visa"];
  function initFilters() {
    const defaults = {role: "All categories", region: "Any region", wp: "Any workplace", sen: "Any level", posted: "Any time"};
    for (const key of filterKeys) {
      const source = $(CONTROLS[key]);
      if (!source.options) continue;
      // Jobs shows totals for the entire index. They don't describe CV matches.
      const choices = Array.from(source.options, item =>
        option(item.value, item.textContent.replace(/ \([\d,]+\)$/, "")));
      if (defaults[key]) choices[0].textContent = defaults[key];
      $("cv-" + key).replaceChildren(...choices);
    }
  }

  function setFilters(st) {
    for (const key of filterKeys) $("cv-" + key).value = st[key] || (key === "role" ? ALL : "");
    for (const key of flags) $("cv-" + key).checked = Boolean(st[key]);
  }

  function readFilters() {
    const st = {};
    for (const key of filterKeys) st[key] = $("cv-" + key).value.trim();
    for (const key of flags) st[key] = $("cv-" + key).checked;
    return st;
  }

  function describeFilters() {
    const st = readFilters();
    const labels = filterKeys.filter(key => st[key] && !(key === "role" && st.role === ALL))
      .map(key => $("cv-" + key).selectedOptions?.[0]?.textContent || st[key]);
    if (st.sal) labels.push("Salary shown");
    if (st.visa) labels.push("Visa sponsorship");
    $("cv-filter-label").textContent = labels.length ? `Job filters (${labels.length})` : "Job filters";
    $("cv-filter-summary").textContent = labels.join(" · ") || "All jobs";
  }

  function changeFilters() {
    describeFilters();
    // Filter edits must never cancel PDF extraction or discard its text.
    if ($("cv-scope").disabled) return;
    const compared = !$("cv-skills").hidden || $("cv-run").disabled;
    if (!compared) return;
    request?.abort();
    request = null;
    $("cv-run").disabled = false;
    $("cv-run").textContent = "Update matches";
    $("cv-results").replaceChildren();
    $("cv-status").textContent = "Filters changed. Choose Update matches to refresh the results.";
  }

  let request, target, taxonomy;
  function resetResults() {
    request?.abort();
    request = null;
    $("cv-edit").hidden = true;
    $("cv-run").textContent = "Compare skills";
    $("cv-results").replaceChildren();
    $("cv-skills").replaceChildren();
    $("cv-skills").hidden = true;
    $("cv-status").textContent = "";
    $("cv-run").disabled = false;
    $("cv-scope").disabled = false;
    $("cv-guide").hidden = false;
  }
  function clear() {
    resetResults();
    $("cv-text").value = "";
    $("cv-file").value = "";
  }
  function open(row) {
    if (!$("tab-cv").hidden && !row) return;
    resetResults();
    target = row;
    const choices = [];
    if (row) choices.push(option("one", cleanTitle(row[S.F.title]) + " · " + S.lk.company[row[S.F.company]]));
    choices.push(option("search", "Search jobs"));
    $("cv-scope").replaceChildren(...choices);
    $("cv-target").hidden = !row;
    $("cv-filters").hidden = Boolean(row);
    $("cv-filters").open = false;
    setFilters(readState());
    describeFilters();
  }
  async function compare() {
    resetResults();
    const text = $("cv-text").value.trim(), scope = $("cv-scope").value;
    const status = $("cv-status");
    if (!text) {
      status.textContent = "Paste your CV, choose a PDF, or try the example.";
      $("cv-text").focus();
      return;
    }
    request = new AbortController();
    const {signal} = request;
    $("cv-run").disabled = true;
    status.textContent = "Checking skills…";
    if (!taxonomy) taxonomy = getJSON("taxonomy.json").then(data => data.skills).catch(() => ({}));
    const aliases = await taxonomy;
    if (signal.aborted) return;
    status.textContent = "";
    $("cv-run").disabled = false;
    const ids = detect(text, S.lk.skills, aliases);
    $("cv-guide").hidden = true;
    $("cv-skills").hidden = false;
    $("cv-skills").innerHTML = `<h2>Skills detected · ${ids.length}</h2>
      <div class="chips">${ids.map(id => `<span class="chip">${skillName(id)}</span>`).join("")}</div>
      <p class="muted">Keyword matches only. Check the original posting for context.</p>`;
    $("cv-edit").hidden = scope === "one";
    const first = scope === "one" ? $("cv-skills") : $("cv-edit");
    if (window.matchMedia("(max-width: 780px)").matches || first.getBoundingClientRect().top < 0) {
      first.scrollIntoView({block: "start"});
    }
    if (scope === "one") {
      $("cv-results").innerHTML = posting(target, new Set(ids), true);
      return;
    }
    if (!ids.length) {
      status.textContent = "No skill names recognized. Try adding specific tools or technologies you use.";
      return;
    }
    $("cv-run").disabled = true;
    status.textContent = "Checking jobs…";
    const st = readFilters();
    try {
      const result = await find(st, ids, signal, percent => {
        if (!signal.aborted) status.textContent = "Checking jobs… " + percent + "%";
      });
      if (!signal.aborted) results(result, ids);
    } catch {
      if (!signal.aborted) status.textContent = "Could not load the jobs. Try again or reload the page.";
    } finally {
      if (!signal.aborted) $("cv-run").disabled = false;
    }
  }
  function bind() {
    const text = $("cv-text"), file = $("cv-file");
    $("cv-clear").onclick = () => { clear(); text.focus(); };
    $("cv-run").onclick = compare;
    $("cv-sample").onclick = () => {
      clear();
      text.value = "I built data pipelines with Python, SQL and Airflow on AWS. I created Tableau dashboards and used Git and Docker.";
      text.focus();
    };
    text.oninput = () => { file.value = ""; resetResults(); };
    initFilters();
    const filters = $("cv-filters");
    $("cv-scope").onchange = () => {
      resetResults();
      filters.hidden = $("cv-scope").value === "one";
    };
    filters.addEventListener("input", changeFilters);
    filters.addEventListener("keydown", event => {
      if (event.key === "Enter" && !event.isComposing && event.target.type === "search") {
        event.preventDefault();
        $("cv-run").click();
      }
    });
    $("cv-reset").onclick = () => {
      setFilters({});
      changeFilters();
    };
    $("cv-edit").onclick = () => {
      filters.open = true;
      $("cv-q").focus({preventScroll: true});
      filters.scrollIntoView({block: "start"});
    };
    file.onchange = async () => {
      const chosen = file.files[0];
      if (!chosen) return;
      resetResults();
      text.value = "";
      request = new AbortController();
      const {signal} = request;
      $("cv-run").disabled = true;
      $("cv-scope").disabled = true;
      $("cv-status").textContent = "Reading the PDF in your browser…";
      try {
        const value = await extract(chosen, signal);
        if (signal.aborted) return;
        text.value = value;
        $("cv-status").textContent = "Review the extracted text, then choose Compare skills.";
      } catch (err) {
        if (signal.aborted) return;
        file.value = "";
        $("cv-status").textContent = /^(Choose a PDF|Paste a shorter|No readable text)/.test(err.message)
          ? err.message : "Could not read this PDF. Try an unlocked text PDF or paste your CV.";
      } finally {
        if (!signal.aborted) {
          $("cv-run").disabled = false;
          $("cv-scope").disabled = false;
        }
      }
    };
    window.addEventListener("pagehide", clear);
  }
  return {bind, open, clear, detect, groups, scan};
})();

// Classic worker shares the site's matching, ranking and insight logic.
importScripts("app.js" + self.location.search);

const indexes = new Map();
let cached = 0;
let companies, locations;

async function indexFor(part, signal) {
  const number = S.meta.shards.indexOf(part);
  if (indexes.has(number)) return indexes.get(number);
  const data = await searchFile(number, null, signal);
  const fields = S.meta.search.indexed;
  if (data.columns.length !== fields.length) throw Error("Invalid search columns");
  const columns = data.columns.map(([values, codes], i) => {
    if (codes.length !== part.count || !values.length) throw Error("Incomplete search index");
    const Type = values.length <= 256 ? Uint8Array : values.length <= 65536 ? Uint16Array : Uint32Array;
    return { field: fields[i], values, codes: new Type(codes) };
  });
  const titles = columns.find(c => c.field === S.F.title);
  const index = { number, columns, titles, folded: titles.values.map(fold), count: part.count };
  signal.throwIfAborted();
  // Bound memory even as the catalog grows beyond the current snapshot.
  while (indexes.size && cached + part.count > 1250000) {
    const key = indexes.keys().next().value;
    cached -= indexes.get(key).count;
    indexes.delete(key);
  }
  indexes.set(number, index);
  cached += part.count;
  return index;
}

function matchingRows(index, terms, test) {
  const {columns, number, titles, folded, count} = index;
  const F = S.F, found = [], row = Array(S.meta.fields.length);
  const company = columns.find(c => c.field === F.company);
  const place = columns.find(c => c.field === F.location);
  for (let i = 0; i < count; i++) {
    // Terms contain no spaces, so none can cross the spaces between fields.
    if (terms.length) {
      const title = folded[titles.codes[i]], employer = companies[company.values[company.codes[i]]];
      const location = locations[place.values[place.codes[i]]];
      if (!terms.some(group => group.every(t => title.includes(t) || employer.includes(t) || location.includes(t)))) continue;
    }
    for (const c of columns) row[c.field] = c.values[c.codes[i]];
    if (!test(row)) continue;
    // A compact row carries an address until it enters a visible page.
    row[F.id] = [number, i];
    found.push(row.slice());
  }
  return found;
}

self.onmessage = async ({data}) => {
  S.pending?.abort();
  if (data.cancel) return;
  if (data.init) {
    Object.assign(S, data.init);
    companies = S.lk.company.map(fold);
    locations = S.lk.location.map(fold);
    return;
  }
  // A short-lived CV worker receives skill IDs only. Never send the CV to a worker.
  if (data.cv) {
    try {
      importScripts("cv.js" + self.location.search);
      const {st, skills} = data.cv;
      const terms = searches(st.q).map(s => fold(s).split(/\s+/));
      const test = compile({...st, q: ""});
      const signal = new AbortController().signal;
      const result = await cvCheck.scan(st, skills, signal, async part => {
        const index = await indexFor(part, signal);
        indexes.clear();
        cached = 0;
        return matchingRows(index, terms, test);
      }, percent => self.postMessage({percent}));
      self.postMessage({result});
    } catch (err) {
      self.postMessage({error: err.message});
    }
    return;
  }
  const {st, limit, id} = data;
  const request = S.pending = new AbortController();
  const terms = searches(st.q).map(s => fold(s).split(/\s+/));
  const test = compile({...st, q: ""});
  let preview = data.preview;
  try {
    const result = await searchParts(st, limit, request.signal, (percent, kept) => {
      const rows = preview && kept.some(g => g.length) ? kept.flat().slice(0, PAGE) : null;
      if (rows) preview = false;
      self.postMessage({id, percent, rows});
    }, {load: indexFor, matches: group => matchingRows(group, terms, test), batch: 4});
    if (!request.signal.aborted) self.postMessage({id, result});
  } catch (err) {
    if (!request.signal.aborted) self.postMessage({id, error: err.message});
  }
};

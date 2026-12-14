// Unit tests for lookup completion in match() and tlsh(), evaluated in Node.
// dict= offers the lookups in scope, column= that lookup's key columns and
// include=[ its columns, so a query never names a lookup or column that is not there.
const { test, expect } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const LOOKUPS = [
  { id: 'l1', name: 'threat_intel', description: 'Known bad IPs', kind: 'network', row_count: 1200, key_column: 'ip',
    columns: [{ name: 'ip', is_key: true }, { name: 'score' }, { name: 'category' }, { name: 'feed-name' }] },
  { id: 'l2', name: 'geo', description: '', kind: 'value', row_count: 3, key_column: 'ip', is_global: true,
    columns: [{ name: 'ip', is_key: true }, { name: 'country' }, { name: 'city' }, { name: 'host', is_key: true }] },
  { id: 'l3', name: 'ua_patterns', description: 'Scanner user agents', kind: 'pattern', row_count: 40, key_column: 'pattern',
    columns: [{ name: 'pattern', is_key: true }, { name: 'tool' }, { name: 'ua', is_key: true, key_match: 'regex' }, { name: 'family', is_key: true }] },
];

function load({ lookups = LOOKUPS, scope = 'fractal:f1' } = {}) {
  const read = (f) => fs.readFileSync(path.join(__dirname, '../../web/static', f), 'utf8');
  const window = {};
  const document = { getElementById() { return null; }, activeElement: null };
  new Function('window', 'navigator', 'document', read('utils.js'))(window, { platform: 'Linux' }, document);

  let token = 0;
  const subs = {};
  const FractalContext = {
    scope,
    currentFractal: { id: 'f1' },
    hasScope() { return !!this.scope; },
    scopeToken() { return token; },
    isScopeStale(t) { return t !== token; },
    subscribe(name, cb) { subs[name] = cb; },
    switchTo(s) { this.scope = s; token++; Object.values(subs).forEach(cb => cb()); },
  };
  const calls = [];
  const server = { lookups };
  const fetch = async (url) => {
    calls.push(url);
    // The list is read when the request is made, so a slow answer carries the old scope's lookups.
    const list = server.lookups;
    if (url === '/api/v1/dictionaries') return { ok: true, json: async () => ({ success: true, data: list }) };
    if (url === '/api/v1/query/reference') return { ok: true, json: async () => ({ functions: [], operators: [] }) };
    return { ok: true, json: async () => ({ data: [], fields: [{ name: 'src_ip', rows: 10 }, { name: 'user', rows: 5 }] }) };
  };
  window.FractalContext = FractalContext;
  new Function('window', 'fetch', 'FractalContext', read('bqlLang.js'))(window, fetch, FractalContext);
  class Event { constructor(type) { this.type = type; } }
  new Function('window', 'document', 'Utils', 'BQLLang', 'Event', read('autocomplete.js'))(window, document, window.Utils, window.BQLLang, Event);
  return { AC: window.Autocomplete, L: window.BQLLang, FractalContext, calls, server, document };
}

// A query with | marking the caret.
function at(q) {
  const i = q.indexOf('|<');
  if (i >= 0) return { value: q.slice(0, i) + q.slice(i + 2), selectionStart: i };
  return { value: q, selectionStart: q.length };
}

async function ready() {
  const env = load();
  await env.L.load();
  env.L.lookups();
  await env.L._lookupFetch;
  return env;
}

const ctxOf = (AC, q) => AC._computeContext(at(q));
const labels = (items) => items.map(i => i.label);

test.describe('context', () => {
  test('dict= in match() is a lookup slot, quoted or not', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | match(dict=')).toMatchObject({ kind: 'lookup', partial: '', quote: '', start: 15, end: 15 });
    expect(ctxOf(AC, '* | match(dict="thr')).toMatchObject({ kind: 'lookup', partial: 'thr', quote: '"', start: 16 });
    expect(ctxOf(AC, "NOT match(dict='th")).toMatchObject({ kind: 'lookup', partial: 'th', quote: "'" });
    expect(ctxOf(AC, '* | match( dict = ge')).toMatchObject({ kind: 'lookup', partial: 'ge', quote: '' });
  });

  test('dict= in tlsh() is a lookup slot too', () => {
    const { AC } = load();
    expect(ctxOf(AC, '| tlsh(field=tlsh, dict="kn')).toMatchObject({ kind: 'lookup', partial: 'kn' });
  });

  test('editing inside a name replaces the whole name and its closing quote', () => {
    const { AC } = load();
    const q = '* | match(dict="thr|<eat", field=ip)';
    const c = ctxOf(AC, q);
    expect(c).toMatchObject({ kind: 'lookup', partial: 'thr', quote: '"' });
    expect(at(q).value.slice(c.start, c.end)).toBe('threat"');
  });

  test('column= reads the lookup from the same call, before or after it', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | match(dict="geo", field=ip, column=')).toMatchObject({ kind: 'lookupColumn', role: 'key', dict: 'geo', partial: '' });
    expect(ctxOf(AC, '* | match(column=i|<, dict=geo, field=ip)')).toMatchObject({ kind: 'lookupColumn', role: 'key', dict: 'geo', partial: 'i' });
  });

  test('a multi-line call nested in a condition still resolves', () => {
    const { AC } = load();
    const q = 'event_id=1\n| NOT match(\n    dict="threat_intel",\n    field=src_ip,\n    column=';
    expect(ctxOf(AC, q)).toMatchObject({ kind: 'lookupColumn', dict: 'threat_intel' });
    expect(ctxOf(AC, 'a=1 OR (b=2 AND match(dict="geo", field=ip, column=')).toMatchObject({ kind: 'lookupColumn', dict: 'geo' });
  });

  test('include=[ completes the current item and knows what is listed', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | match(dict="geo", field=ip, column=ip, include=[country, ci'))
      .toMatchObject({ kind: 'lookupColumn', role: 'include', dict: 'geo', partial: 'ci', listed: ['country'] });
    expect(ctxOf(AC, '* | match(dict="geo", field=ip, column=ip, include=[|<country])'))
      .toMatchObject({ kind: 'lookupColumn', role: 'include', partial: '', listed: [] });
    expect(ctxOf(AC, '* | match(dict="geo", include=[city, |<, country], field=ip)'))
      .toMatchObject({ role: 'include', partial: '', listed: ['city', 'country'] });
  });

  test('field= in match() completes log field names', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | match(dict="geo", field=sr')).toMatchObject({ kind: 'fieldName', partial: 'sr' });
  });

  test('comments neither open nor confuse a lookup slot', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | head(5) // match(dict=').kind).toBe('comment');
    const q = "// don't (count) this\n* | match( // pick one\n  dict=\"geo\", field=ip, column=";
    expect(ctxOf(AC, q)).toMatchObject({ kind: 'lookupColumn', role: 'key', dict: 'geo' });
  });

  test('outside match() nothing changes', () => {
    const { AC } = load();
    expect(ctxOf(AC, '* | groupby(dict=').kind).toBe('value');
    expect(ctxOf(AC, 'dict=').kind).toBe('value');
    expect(ctxOf(AC, 'msg="match(dict=').kind).not.toBe('lookup');
    expect(ctxOf(AC, '* | match(dict="geo") | column=').kind).toBe('value');
    expect(ctxOf(AC, '* | tlsh(field=x, column=').kind).not.toBe('lookupColumn');
  });
});

test.describe('lookup list', () => {
  test('is fetched once per scope and refetched after a scope change', async () => {
    const env = await ready();
    const n = () => env.calls.filter(u => u === '/api/v1/dictionaries').length;
    env.L.lookups();
    env.L.lookups();
    expect(n()).toBe(1);
    env.FractalContext.switchTo('fractal:f2');
    expect(env.L.lookups()).toEqual([]);
    await env.L._lookupFetch;
    expect(n()).toBe(2);
    expect(env.L.lookups().length).toBe(3);
  });

  test('a response for a scope since left is dropped', async () => {
    const env = load();
    await env.L.load();
    env.L.lookups();
    const pending = env.L._lookupFetch;
    env.FractalContext.switchTo('fractal:f2');
    env.server.lookups = [LOOKUPS[1]];
    await pending;
    expect(env.L.lookups()).toEqual([]);
    await env.L._lookupFetch;
    expect(env.L.lookups().map(l => l.name)).toEqual(['geo']);
  });

  test('nothing is fetched with no scope', async () => {
    const env = load({ scope: '' });
    await env.L.load();
    expect(env.L.lookups()).toEqual([]);
    expect(env.calls).not.toContain('/api/v1/dictionaries');
  });

  test('is revalidated once it is old, and listeners hear the answer', async () => {
    const env = await ready();
    env.L._lookupAt -= env.L.lookupTTL + 1;
    let heard = 0;
    env.L.lookups(() => heard++);
    await env.L._lookupFetch;
    expect(heard).toBe(1);
  });

  test('a scope lookup wins over a global of the same name', async () => {
    const env = load({ lookups: [
      { name: 'dup', is_global: true, fractal_id: 'f9', kind: 'value', columns: [], created_at: '2026-01-01T00:00:00Z' },
      { name: 'dup', fractal_id: 'f1', kind: 'pattern', columns: [], created_at: '2026-06-01T00:00:00Z' },
    ] });
    await env.L.load();
    env.L.lookups();
    await env.L._lookupFetch;
    expect(env.L.lookup('dup').kind).toBe('pattern');
  });
});

test.describe('suggestions', () => {
  test('dict= lists the lookups with kind and size, inserted quoted', async () => {
    const { AC } = await ready();
    const items = AC._buildItems(ctxOf(AC, '* | match(dict='));
    expect(labels(items)).toEqual(['geo', 'threat_intel', 'ua_patterns']);
    const ti = items.find(i => i.label === 'threat_intel');
    expect(ti.insert).toBe('"threat_intel"');
    expect(ti.detail).toBe('network · 1.2k rows');
    expect(ti.desc).toBe('Known bad IPs');
    expect(items.find(i => i.label === 'geo').desc).toBe('global');
  });

  test('typing after an opening quote closes it', async () => {
    const { AC } = await ready();
    const items = AC._buildItems(ctxOf(AC, "* | match(dict='ua"));
    expect(labels(items)).toEqual(['ua_patterns']);
    expect(items[0].insert).toBe("ua_patterns'");
  });

  test('column= offers only key columns, with how each matches', async () => {
    const { AC } = await ready();
    const keys = AC._buildItems(ctxOf(AC, '* | match(dict="ua_patterns", field=ua, column='));
    expect(labels(keys)).toEqual(['pattern', 'ua', 'family']);
    expect(keys.map(k => k.detail)).toEqual(['regex key', 'regex key', 'key']);
    const net = AC._buildItems(ctxOf(AC, '* | match(dict=threat_intel, field=ip, column='));
    expect(labels(net)).toEqual(['ip']);
    expect(net[0].detail).toBe('CIDR key');
  });

  test('include=[ offers every column not already listed, quoting odd names', async () => {
    const { AC } = await ready();
    const items = AC._buildItems(ctxOf(AC, '* | match(dict="threat_intel", field=ip, column=ip, include=[score, '));
    expect(labels(items)).toEqual(['ip', 'category', 'feed-name']);
    expect(items.find(i => i.label === 'feed-name').insert).toBe('"feed-name"');
  });

  test('an unknown lookup suggests no columns', async () => {
    const { AC } = await ready();
    expect(AC._buildItems(ctxOf(AC, '* | match(dict="nope", column='))).toEqual([]);
  });

  test('field= suggests log fields only', async () => {
    const { AC } = await ready();
    const items = AC._buildItems(ctxOf(AC, '* | match(dict="geo", field=src'));
    expect(labels(items)).toEqual(['src_ip']);
    expect(items[0].kind).toBe('field');
  });

  test('accepting a lookup mid-name replaces it whole', async () => {
    const { AC } = await ready();
    const ta = { ...at('* | match(dict="thr|<eat", field=ip)'), setSelectionRange(a) { this.selectionStart = a; }, focus() {}, dispatchEvent() {} };
    AC._acAnchor = ta;
    AC._ctx = AC._computeContext(ta);
    AC._items = AC._buildItems(AC._ctx);
    AC._accept(0);
    expect(ta.value).toBe('* | match(dict="threat_intel", field=ip)');
    expect(ta.selectionStart).toBe('* | match(dict="threat_intel"'.length);
  });
});

test.describe('ghost text', () => {
  test('completes a typed prefix of a lookup and its closing quote', async () => {
    const { AC } = await ready();
    const c = ctxOf(AC, '* | match(dict="thr');
    expect(AC._pickGhost(c, AC._buildItems(c))).toMatchObject({ suffix: 'eat_intel"' });
  });

  test('offers the only key column before anything is typed', async () => {
    const { AC } = await ready();
    const c = ctxOf(AC, '* | match(dict="threat_intel", field=ip, column=');
    expect(AC._pickGhost(c, AC._buildItems(c))).toMatchObject({ suffix: 'ip' });
  });

  test('does not guess between several lookups before anything is typed', async () => {
    const { AC } = await ready();
    const c = ctxOf(AC, '* | match(dict=');
    expect(AC._pickGhost(c, AC._buildItems(c))).toBeNull();
  });

  test('lookups arriving while typing keep the pending reveal', async () => {
    const env = load();
    await env.L.load();
    const ta = at('* | match(dict=');
    env.document.activeElement = ta;
    env.AC._onInput(ta, true);
    expect(env.AC._idleTimer).not.toBeNull();
    await env.L._lookupFetch;
    expect(env.AC._idleTimer).not.toBeNull();
    env.AC._clearIdle();
  });

  test('a lookup slot reveals the menu on its own', async () => {
    const { AC } = await ready();
    expect(AC._shouldAutoReveal(ctxOf(AC, '* | match(dict='))).toBe(true);
    expect(AC._shouldAutoReveal(ctxOf(AC, '* | match(dict="geo", column='))).toBe(true);
  });
});

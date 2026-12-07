import { createHash } from 'node:crypto';

// Check the transaction log first; scan data files only when its version changes.
export function createReader(db, path, symbol) {
  let version, snapshot;
  async function query(sql, ...params) {
    const result = await db.runAndReadAll(sql, params);
    return result.getRowObjectsJson();
  }
  return async function read() {
    const [entry] = await query(`SELECT max(regexp_extract(file, '/([0-9]{20})[.]json$', 1)) AS version
      FROM glob(?) WHERE regexp_matches(file, '/[0-9]{20}[.]json$')`, `${path}/_delta_log/*.json`);
    if (!entry?.version) throw Error('Gold is not initialized. Run a session or maintenance gold.');
    if (snapshot && entry.version === version) return snapshot;
    const gold = await query(`SELECT symbol,
      strftime(window_start, '%Y-%m-%dT%H:%M:%SZ') AS window_start,
      strftime(window_end, '%Y-%m-%dT%H:%M:%SZ') AS window_end,
      volume, vwap
      FROM delta_scan(?) WHERE symbol = ? ORDER BY window_end DESC LIMIT 100`, path, symbol);
    // Hash only plotted values, not the check timestamp or commit version.
    const etag = '"' + createHash('sha256').update(JSON.stringify(gold)).digest('hex') + '"';
    version = entry.version;
    snapshot = { symbol, gold, etag, version, updated: new Date().toISOString() };
    return snapshot;
  };
}

// Coalesce overlapping browser requests into a single storage check.
export function createRefresh(read, interval = 1000, now = Date.now) {
  let pending, cached, lastStart = -Infinity;
  return function refresh() {
    if (pending) return pending;
    if (cached && now() - lastStart < interval) return Promise.resolve(cached);
    lastStart = now();
    pending = Promise.resolve().then(read).then(data => {
      cached = data;
      return data;
    }).catch(error => {
      cached = undefined;
      throw error;
    }).finally(() => { pending = undefined; });
    return pending;
  };
}

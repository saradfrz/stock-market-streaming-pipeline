export async function openReader(account, symbol) {
  if (!/^[a-z0-9]{3,24}$/.test(account)) throw Error('Set MARKET_STORAGE_ACCOUNT to the Azure storage account name.');
  if (typeof symbol !== 'string' || symbol.length > 16 || !/^[A-Z][A-Z0-9]*(?:[.-][A-Z0-9]+)*$/.test(symbol)) {
    throw Error('Set a valid uppercase symbol in the root config.json.');
  }
  const { DuckDBInstance } = await import('@duckdb/node-api');
  const instance = await DuckDBInstance.create(':memory:');
  const db = await instance.connect();
  for (const extension of ['azure', 'delta']) {
    await db.run('INSTALL ' + extension);
    await db.run('LOAD ' + extension);
  }
  await db.run(`CREATE SECRET (TYPE azure, PROVIDER credential_chain, CHAIN 'cli', ACCOUNT_NAME '${account}')`);
  await db.run("SET TimeZone = 'UTC'");
  console.log(`Reading Azure Delta: ${account}/data/${symbol}/gold_streaming`);
  return createReader(db, layer => `az://data/${symbol}/${layer}`, symbol);
}

export function createReader(db, path, symbol, now = Date.now) {
  const goldPath = path('gold_streaming');
  let gold = [], lastSuccessfulRefresh = null;
  return async function snapshot(report = () => {}) {
    report('Gold: reading Delta table');
    try {
      const result = await db.runAndReadAll(`SELECT * REPLACE (
        strftime(window_start, '%Y-%m-%dT%H:%M:%SZ') AS window_start,
        strftime(window_end, '%Y-%m-%dT%H:%M:%SZ') AS window_end)
        FROM delta_scan(?) WHERE symbol = ? ORDER BY window_end DESC LIMIT 100`, [goldPath, symbol]);
      gold = result.getRowObjectsJson();
      lastSuccessfulRefresh = new Date(now()).toISOString();
      return {symbol, gold, lastSuccessfulRefresh};
    } catch (error) {
      const message = error.message || String(error);
      console.warn('[gold]', message);
      return {symbol, gold, lastSuccessfulRefresh, goldWarning: `${goldPath}: ${message}`};
    }
  };
}

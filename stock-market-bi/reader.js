import { DuckDBInstance } from '@duckdb/node-api';

const sortColumns = [
  "date_trunc('second', CAST(event_time_raw AS TIMESTAMP))",
  "rpad(regexp_extract(event_time_raw, '[.]([0-9]+)', 1), 9, '0')",
  'trade_id', 'exchange', 'event_time_raw'
];
const descending = sortColumns.map(column => column + ' DESC').join(', ');

export async function openReader(account, symbol) {
  if (!/^[a-z0-9]{3,24}$/.test(account)) throw Error('Set MARKET_STORAGE_ACCOUNT to the Azure storage account name.');
  if (typeof symbol !== 'string' || symbol.length > 16 || !/^[A-Z][A-Z0-9]*(?:[.-][A-Z0-9]+)*$/.test(symbol)) {
    throw Error('Set a valid uppercase symbol in the root config.json.');
  }
  const instance = await DuckDBInstance.create(':memory:');
  const db = await instance.connect();
  for (const extension of ['azure', 'delta']) {
    await db.run('INSTALL ' + extension);
    await db.run('LOAD ' + extension);
  }
  await db.run(`CREATE SECRET (TYPE azure, PROVIDER credential_chain, CHAIN 'cli', ACCOUNT_NAME '${account}')`);
  await db.run("SET TimeZone = 'UTC'");
  return createReader(db, layer => `delta_scan('az://data/${symbol}/${layer}')`, symbol);
}

export function createReader(db, scan, symbol) {
  async function query(sql, ...params) {
    const result = params.length ? await db.runAndReadAll(sql, params) : await db.runAndReadAll(sql);
    return result.getRowObjectsJson();
  }
  return async function snapshot(report = () => {}) {
    const result = {symbol, silver: [], gold: [], checked: new Date().toISOString()};
    report('Silver: reading committed trades');
    await db.run(`CREATE OR REPLACE TEMP TABLE trades AS
      SELECT symbol,event_time,event_time_raw,exchange,trade_id,price,size,tape
      FROM ${scan('silver')} WHERE symbol = ?`, [symbol]);
    report('Silver: reading recent trades');
    result.silver = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
      price,size,tape FROM trades ORDER BY ${descending} LIMIT 100`);
    try {
      report('Gold: reading native streaming windows');
      result.gold = await query(`SELECT symbol,
        strftime(window_start, '%Y-%m-%dT%H:%M:%SZ') AS window_start,
        strftime(window_end, '%Y-%m-%dT%H:%M:%SZ') AS window_end,
        trade_count,volume,mean_price,vwap,open,high,low,close
        FROM ${scan('gold_streaming')} WHERE symbol = ? ORDER BY window_end DESC LIMIT 100`, symbol);
    } catch (error) {
      console.warn('Streaming Gold:', error.message);
      result.goldWarning = 'Native Gold unavailable. Deploy and run a session or maintenance gold.';
    }
    return result;
  };
}

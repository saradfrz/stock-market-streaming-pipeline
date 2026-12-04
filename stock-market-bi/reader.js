import { DuckDBInstance } from '@duckdb/node-api';

const sortColumns = [
  "date_trunc('second', CAST(event_time_raw AS TIMESTAMP))",
  "rpad(regexp_extract(event_time_raw, '[.]([0-9]+)', 1), 9, '0')",
  'trade_id', 'exchange', 'event_time_raw'
];
const order = sortColumns.join(', ');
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
    const result = {symbol, silver: [], gold: [], bars: [], windows: [], members: [], checked: new Date().toISOString()};
    report('Silver: reading committed trades');
    await db.run(`CREATE OR REPLACE TEMP TABLE trades AS
      SELECT symbol,event_time,event_time_raw,exchange,trade_id,price,size,tape
      FROM ${scan('silver')} WHERE symbol = ?`, [symbol]);
    report('Silver: reading recent trades');
    result.silver = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
      price,size,tape FROM trades ORDER BY ${descending} LIMIT 100`);
    report('Silver: computing minute bars');
    result.bars = await query(`SELECT strftime(date_trunc('minute', event_time), '%Y-%m-%dT%H:%M:00Z') AS minute,
      first(price ORDER BY ${order}) AS open, max(price) AS high, min(price) AS low,
      last(price ORDER BY ${order}) AS close, count(*) AS trade_count,
      sum(price * CAST(size AS DECIMAL(18,0))) / sum(size) AS vwap
      FROM trades GROUP BY 1 ORDER BY 1`);
    try {
      report('Gold: reading committed windows');
      await db.run(`CREATE OR REPLACE TEMP TABLE gold_windows AS SELECT * FROM ${scan('gold')} WHERE symbol = ?`, [symbol]);
      report('Gold: sampling rolling metrics');
      result.windows = await query(`WITH sampled AS (
        SELECT *, date_trunc('minute', CAST(event_time_raw AS TIMESTAMP)) AS bucket FROM gold_windows
      )
      SELECT strftime(bucket, '%Y-%m-%dT%H:%M:00Z') AS minute, window_start,
        event_time_raw AS window_end, mean_10 AS mean, vwap AS weighted FROM sampled
      QUALIFY row_number() OVER (PARTITION BY bucket ORDER BY ${descending}) = 1 ORDER BY bucket`);
      report('Gold: selecting recent windows');
      await db.run(`CREATE OR REPLACE TEMP TABLE recent_gold AS
        SELECT * FROM gold_windows ORDER BY ${descending} LIMIT 100`);
      result.gold = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
        window_start,trade_count,mean_10,vwap,open,high,low,close,window_keys FROM recent_gold
        ORDER BY ${descending}`);
      report('Silver: loading members of Gold windows');
      result.members = await query(`WITH members AS (
        SELECT symbol, unnest(from_json(window_keys, '[["VARCHAR"]]')) AS k FROM recent_gold
      )
      SELECT s.symbol,s.event_time_raw,s.exchange,CAST(s.trade_id AS VARCHAR) AS id,s.price,s.size
      FROM trades AS s SEMI JOIN members AS m ON s.symbol=m.symbol
        AND s.event_time_raw=m.k[1] AND s.exchange=m.k[2] AND s.trade_id=CAST(m.k[3] AS BIGINT)
      ORDER BY ${order}`);
    } catch (error) {
      console.warn('Gold:', error.message);
      result.goldWarning = 'Gold unavailable. Deploy the updated workload and run maintenance gold. Check the reader terminal for the query error.';
    }
    return result;
  };
}

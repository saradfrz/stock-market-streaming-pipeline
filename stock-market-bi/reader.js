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
  return async function snapshot() {
    const [latest] = await query(`SELECT TRY_CAST(payload AS JSON)->>'$.run_id' AS run_id FROM ${scan('bronze')}
      WHERE (TRY_CAST(payload AS JSON)->>'$.run_id') IS NOT NULL ORDER BY kafka_timestamp DESC, partition DESC, "offset" DESC LIMIT 1`);
    const run = process.env.MARKET_RUN_ID || latest?.run_id;
    const result = { symbol, run, silver: [], gold: [], bars: [], windows: [], checked: new Date().toISOString() };
    if (!run) return result;
    await db.run(`CREATE OR REPLACE TEMP TABLE run_keys AS
      SELECT DISTINCT TRY_CAST(payload AS JSON)->>'$.symbol' AS symbol, TRY_CAST(payload AS JSON)->>'$.trade.t' AS event_time_raw,
        TRY_CAST(payload AS JSON)->>'$.trade.x' AS exchange, TRY_CAST(TRY_CAST(payload AS JSON)->>'$.trade.i' AS BIGINT) AS trade_id
      FROM ${scan('bronze')} WHERE (TRY_CAST(payload AS JSON)->>'$.run_id') = ?`, [run]);
    const matched = layer => `FROM ${scan(layer)} SEMI JOIN run_keys USING(symbol,event_time_raw,exchange,trade_id)`;
    await db.run(`CREATE OR REPLACE TEMP TABLE trades AS SELECT * ${matched('silver')}`);
    result.silver = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
      price,size,tape FROM trades ORDER BY ${descending} LIMIT 100`);
    result.bars = await query(`SELECT strftime(date_trunc('minute', event_time), '%Y-%m-%dT%H:%M:00Z') AS minute,
      first(price ORDER BY ${order}) AS open, max(price) AS high, min(price) AS low,
      last(price ORDER BY ${order}) AS close, count(*) AS trade_count,
      sum(price * CAST(size AS DECIMAL(18,0))) / sum(size) AS vwap
      FROM trades GROUP BY 1 ORDER BY 1`);
    try {
      await db.run(`CREATE OR REPLACE TEMP TABLE run_gold AS SELECT * ${matched('gold')}`);
      result.windows = await query(`WITH sampled AS (
        SELECT *, date_trunc('minute', CAST(event_time_raw AS TIMESTAMP)) AS bucket FROM run_gold
      )
      SELECT strftime(bucket, '%Y-%m-%dT%H:%M:00Z') AS minute, window_start,
        event_time_raw AS window_end, mean_10 AS mean, vwap AS weighted FROM sampled
      QUALIFY row_number() OVER (PARTITION BY bucket ORDER BY ${descending}) = 1 ORDER BY bucket`);
      await db.run(`CREATE OR REPLACE TEMP TABLE recent_gold AS
        SELECT * FROM run_gold ORDER BY ${descending} LIMIT 100`);
      result.gold = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
        window_start,trade_count,mean_10,vwap,open,high,low,close,window_keys FROM recent_gold
        ORDER BY ${descending}`);
      result.members = await query(`WITH members AS (
        SELECT symbol, unnest(from_json(window_keys, '[["VARCHAR"]]')) AS k FROM recent_gold
      )
      SELECT s.symbol,s.event_time_raw,s.exchange,CAST(s.trade_id AS VARCHAR) AS id,s.price,s.size
      FROM ${scan('silver')} AS s SEMI JOIN members AS m ON s.symbol=m.symbol
        AND s.event_time_raw=m.k[1] AND s.exchange=m.k[2] AND s.trade_id=CAST(m.k[3] AS BIGINT)
      ORDER BY ${order}`);
    } catch (error) {
      console.warn('Gold:', error.message);
      result.goldWarning = 'Gold unavailable. Deploy the updated workload and run maintenance gold. Check the reader terminal for the query error.';
    }
    return result;
  };
}

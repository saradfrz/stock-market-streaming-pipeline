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
    // Sample the trailing ten trades at the last trade of each observed minute.
    result.windows = await query(`WITH rolling AS (
      SELECT *, date_trunc('minute', event_time) AS bucket,
        first_value(event_time_raw) OVER w AS window_start,
        count(*) OVER w AS n, avg(price) OVER w AS mean,
        sum(price * CAST(size AS DECIMAL(18,0))) OVER w / nullif(sum(size) OVER w, 0) AS weighted
      FROM trades WINDOW w AS (PARTITION BY symbol ORDER BY ${order} ROWS BETWEEN 9 PRECEDING AND CURRENT ROW)
    )
    SELECT strftime(bucket, '%Y-%m-%dT%H:%M:00Z') AS minute,
      window_start, event_time_raw AS window_end, mean, weighted
    FROM rolling WHERE n = 10
    QUALIFY row_number() OVER (PARTITION BY bucket ORDER BY ${descending}) = 1
    ORDER BY bucket`);
    try {
      result.gold = await query(`SELECT symbol,event_time_raw,exchange,CAST(trade_id AS VARCHAR) AS id,
        window_start,trade_count,mean_10,open,high,low,close ${matched('gold')}
        ORDER BY ${descending} LIMIT 100`);
    } catch (error) {
      console.warn('Gold:', error.message);
      result.goldWarning = 'Gold unavailable. Check its first commit, storage access and the reader terminal.';
    }
    return result;
  };
}

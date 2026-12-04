import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { openReader } from './reader.js';

const config = JSON.parse((await readFile(new URL('../config.json', import.meta.url), 'utf8')).replace(/^\uFEFF/, ''));
const snapshot = await openReader(process.env.MARKET_STORAGE_ACCOUNT || '', config.symbol);
let cached, pending, cachedAt = 0;
let stage, started, failure, failedAt;
function report(name) {
  stage = name;
  started = Date.now();
  console.log('[snapshot]', new Date(started).toISOString(), name);
}
function refresh() {
  if (cached && Date.now() - cachedAt < 55000) return cached;
  if (failure && Date.now() - failedAt < 55000) throw failure;
  pending ??= snapshot(report).then(data => {
    failure = null;
    console.log('[snapshot] Ready');
    cached = data;
    cachedAt = Date.now();
    return data;
  }).catch(error => {
    failedAt = Date.now();
    failure = Error(stage + ' failed. See the npm terminal for the DuckDB error.');
    console.error('[snapshot]', failure.message, error.message);
    throw failure;
  }).finally(() => { pending = null; });
  return pending;
}

const types = { html: 'text/html', js: 'text/javascript', css: 'text/css' };
createServer(async (req, res) => {
  if (req.headers.host !== '127.0.0.1:4173' && req.headers.host !== 'localhost:4173') {
    res.writeHead(403).end(); return;
  }
  if (req.method !== 'GET') { res.writeHead(405).end(); return; }
  const path = req.url;
  res.setHeader('Cache-Control', 'no-store');
  if (path === '/api/snapshot' || path === '/api/snapshot?progress=1') {
    res.setHeader('Content-Type', 'application/json');
    try {
      const result = refresh();
      if (pending && path.endsWith('?progress=1')) {
        pending.catch(() => {});
        res.writeHead(202).end(JSON.stringify({stage, elapsedSeconds: Math.floor((Date.now()-started)/1000)}));
      } else {
        res.end(JSON.stringify(await result));
      }
    }
    catch (error) {
      console.error('Snapshot:', error.message);
      res.writeHead(503).end(JSON.stringify({error:failure?.message || 'Could not read the Delta tables. Check the reader terminal.'}));
    }
    return;
  }
  if (path !== '/' && !/^\/assets\/[\w-]+\.(js|css)$/.test(path)) {
    res.writeHead(404).end(); return;
  }
  const file = path === '/' ? '/index.html' : path;
  try {
    const data = await readFile(new URL('./dist' + file, import.meta.url));
    res.setHeader('Content-Type', types[file.split('.').pop()]);
    res.end(path === '/' ? data.toString('utf8').replaceAll('__MARKET_SYMBOL__', config.symbol) : data);
  } catch { res.writeHead(404).end(); }
}).listen(4173, '127.0.0.1', () => console.log('Open http://127.0.0.1:4173'));

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { openReader } from './reader.js';

const config = JSON.parse((await readFile(new URL('../config.json', import.meta.url), 'utf8')).replace(/^\uFEFF/, ''));
const snapshot = await openReader(process.env.MARKET_STORAGE_ACCOUNT || '', config.symbol);
let cached, pending, cachedAt = 0;
function refresh() {
  if (cached && Date.now() - cachedAt < 55000) return cached;
  pending ??= snapshot().then(data => {
    cached = data;
    cachedAt = Date.now();
    return data;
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
  if (path === '/api/snapshot') {
    res.setHeader('Content-Type', 'application/json');
    try { res.end(JSON.stringify(await refresh())); }
    catch (error) {
      console.error('Snapshot:', error.message);
      res.writeHead(503).end(JSON.stringify({error:'Could not read the Delta tables. Check the reader terminal and Azure access.'}));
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

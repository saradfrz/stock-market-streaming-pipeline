import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { openReader } from './reader.js';
import { createRefresh } from './snapshot.js';

const config = JSON.parse((await readFile(new URL('../config.json', import.meta.url), 'utf8')).replace(/^\uFEFF/, ''));
const snapshot = await openReader(process.env.MARKET_STORAGE_ACCOUNT || '', config.symbol);
let stage = 'Gold: reading Delta table', started = Date.now();
function report(name) {
  stage = name;
  started = Date.now();
}
const refresh = createRefresh(() => snapshot(report));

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
      const {cached, pending, error} = refresh(path === '/api/snapshot');
      const progress = pending ? {stage, elapsedSeconds: Math.floor((Date.now()-started)/1000)} : null;
      if (cached) {
        res.end(JSON.stringify({...cached, ...(error ? {refreshWarning: error.message} : {}), ...(progress ? {progress} : {})}));
      } else if (error) {
        res.writeHead(503).end(JSON.stringify({error: error.message}));
      } else if (pending) {
        res.writeHead(202).end(JSON.stringify(progress));
      } else {
        res.writeHead(202).end(JSON.stringify({stage, elapsedSeconds: 0}));
      }
    } catch (error) {
      console.error('Snapshot:', error.message);
      res.writeHead(503).end(JSON.stringify({error: error.message}));
    }
    return;
  }
  if (path !== '/' && !/^\/assets\/[\w.-]+\.(js|css)$/.test(path)) {
    res.writeHead(404).end(); return;
  }
  const file = path === '/' ? '/index.html' : path;
  try {
    const data = await readFile(new URL('./dist' + file, import.meta.url));
    res.setHeader('Content-Type', types[file.split('.').pop()]);
    res.end(path === '/' ? data.toString('utf8').replaceAll('__MARKET_SYMBOL__', config.symbol) : data);
  } catch { res.writeHead(404).end(); }
}).listen(4173, '127.0.0.1', () => console.log('Open http://127.0.0.1:4173'));

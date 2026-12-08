import React, {useEffect, useState} from 'react';
import {createRoot} from 'react-dom/client';
import {Chart} from './charts.jsx';
import './style.css';
import {REFRESH_MS} from './snapshot.js';

function useSnapshot() {
  const [data, setData] = useState(null);
  const [error, setError] = useState('');
  const [progress,setProgress] = useState('');
  useEffect(() => {
    const abort = new AbortController();
    let timer, previous, cycleStarted;
    async function poll(statusOnly = false) {
      if (!statusOnly) cycleStarted = Date.now();
      let pending = false;
      try {
        const response = await fetch(statusOnly ? '/api/snapshot?progress=1' : '/api/snapshot', {signal: abort.signal, cache:'no-store'});
        const raw = await response.text();
        const body = JSON.parse(raw);
        if (response.status === 202) {
          pending = true;
          setError('');
          setProgress(body.stage + ' · ' + body.elapsedSeconds + 's');
        } else {
          if (!response.ok) throw Error(body.error || 'Refresh failed');
          const {progress: currentProgress, ...snapshot} = body;
          pending = !!currentProgress;
          const serialized = JSON.stringify(snapshot);
          if (serialized !== previous) { setData(snapshot); previous = serialized; }
          setError('');
          setProgress(currentProgress ? currentProgress.stage + ' · ' + currentProgress.elapsedSeconds + 's' : '');
        }
      } catch (e) {
        if (!abort.signal.aborted) { setError(e.message); setProgress(''); }
      } finally {
        if (!abort.signal.aborted) timer = setTimeout(() => poll(pending), pending ? 3000 : Math.max(1000, REFRESH_MS - (Date.now() - cycleStarted)));
      }
    }
    poll();
    return () => { clearTimeout(timer); abort.abort(); };
  }, []);
  return {data, error, progress};
}

const gold = [['window_start','Window start (UTC)'],['window_end','Window end (UTC)'],['trade_count','Trades'],['volume','Shares'],['mean_price','Mean price'],['vwap','VWAP'],['open','Open'],['high','High'],['low','Low'],['close','Close']];
function Records({title,cols,rows,empty}) {
  return <section className="panel"><div className="cardhead"><h2>{title}</h2><small>Latest {rows.length} of up to 100</small></div>
    <div className="scroll"><table><thead><tr>{cols.map(([k,label])=><th key={k}>{label}</th>)}</tr></thead>
    <tbody>{rows.map(r=><tr key={JSON.stringify([r.symbol,r.event_time_raw,r.exchange,r.id,r.window_start,r.window_end])}>{cols.map(([k])=><td key={k}>{r[k]==null?'—':['price','mean_price','vwap','open','high','low','close'].includes(k)?Number(r[k]).toFixed(5):r[k]}</td>)}</tr>)}</tbody></table></div>
    {!rows.length && <p className="empty">{empty}</p>}</section>;
}

const empty = [];
const symbol = document.querySelector('meta[name="market-symbol"]').content;
function Dashboard({data}) {
  const windows = [...(data?.gold || empty)].reverse();
  return <>
    {(!windows.length || windows.some(r => ['open','high','low','close'].every(k => r[k] != null))) && <Chart metric="ohlc" rows={windows.filter(r => ['open','high','low','close'].every(k => r[k] != null))}/>} 
    <div className="pair"><Chart metric="volume" rows={windows}/><Chart metric="vwap" rows={windows}/></div>
    <Records title="Gold · native streaming windows" cols={gold} rows={data?.gold || empty} empty={data?.goldWarning || 'Waiting for committed event-time windows.'}/>
  </>;
}

function App() {
  const {data,error,progress} = useSnapshot();
  const latest = data?.gold?.[0];
  const warning = data?.goldWarning || data?.refreshWarning;
  const price = Number(latest?.vwap);
  const hasVWAP = latest?.vwap != null && latest.vwap !== '' && Number.isFinite(price);
  return <main>
    <header>
      <div className="instrument">
        <p className="masthead">Market Pulse</p>
        <h1>{symbol}</h1>
        <p className="header-note">Gold Delta Lake · refreshes every {REFRESH_MS / 1000} seconds. Event-time windows span 60 seconds.</p>
      </div>
      <div className="quote">
        <p className="metric-label">Latest window VWAP</p>
        <div className="quote-price">{hasVWAP ? price.toFixed(5) : '—'} {hasVWAP && <small>USD</small>}</div>
        <p className="header-note">{hasVWAP
          ? 'Window ending ' + latest.window_end.slice(0, 19).replace('T', ' ') + ' UTC'
          : data?.goldWarning ? 'Gold data unavailable.' : 'Waiting for a trading window.'}</p>
      </div>
    </header>
    <div className="status"><span><b className={error||warning?'warn':''}/> {error?'Refresh failed':progress || (warning?'Gold read incomplete': (data?'Connected to Gold':'Connecting to Gold…'))}</span>
      <span>Refresh every {REFRESH_MS / 1000} seconds · Last successful read: {data?.lastSuccessfulRefresh ? new Date(data.lastSuccessfulRefresh).toLocaleTimeString() : '—'}</span></div>
    {data?.refreshWarning && <p role="alert">{data.refreshWarning}</p>}
    {data?.goldWarning && <p role="alert">{data.goldWarning}</p>}
    {error && <p role="alert">{error} {data?'Showing the last successful read.':''}</p>}
    <Dashboard data={data}/>
  </main>;
}
createRoot(document.getElementById('root')).render(<App/>);

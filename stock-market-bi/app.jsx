import React, {useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
import {Chart, useVisibleMinutes} from './charts.jsx';
import './style.css';
import {WindowExplorer} from './window.jsx';

function useSnapshot() {
  const [data, setData] = useState(null);
  const [error, setError] = useState('');
  const [progress,setProgress] = useState('');
  useEffect(() => {
    const abort = new AbortController();
    let timer;
    async function poll() {
      let delay = 60000;
      try {
        const response = await fetch('/api/snapshot?progress=1', {signal: abort.signal, cache:'no-store'});
        const body = await response.json();
        if (response.status === 202) {
          setError('');
          setProgress(body.stage + ' · ' + body.elapsedSeconds + 's');
          delay = 2000;
        } else {
          if (!response.ok) throw Error(body.error || 'Refresh failed');
          setData(body); setError(''); setProgress('');
        }
      } catch (e) {
        if (!abort.signal.aborted) { setError(e.message); setProgress(''); }
      } finally {
        if (!abort.signal.aborted) timer = setTimeout(poll, delay);
      }
    }
    poll();
    return () => { clearTimeout(timer); abort.abort(); };
  }, []);
  return {data, error, progress};
}

const silver = [['event_time_raw','Event time (UTC)'],['symbol','Symbol'],['exchange','Exchange'],['id','Trade ID'],['price','Price'],['size','Shares'],['tape','Tape']];
const gold = [['event_time_raw','Window end (UTC)'],['window_start','Window start (UTC)'],['id','Trade ID'],['exchange','Exchange'],['trade_count','Trades'],['mean_10','Mean price'],['vwap','10-trade VWAP'],['open','Open'],['high','High'],['low','Low'],['close','Close']];
function Records({title,cols,rows,empty}) {
  return <section className="panel"><div className="cardhead"><h2>{title}</h2><small>Latest {rows.length} of up to 100</small></div>
    <div className="scroll"><table><thead><tr>{cols.map(([k,label])=><th key={k}>{label}</th>)}</tr></thead>
    <tbody>{rows.map(r=><tr key={JSON.stringify([r.symbol,r.event_time_raw,r.exchange,r.id])}>{cols.map(([k])=><td key={k}>{r[k]??'—'}</td>)}</tr>)}</tbody></table></div>
    {!rows.length && <p className="empty">{empty}</p>}</section>;
}

const empty = [];
const symbol = document.querySelector('meta[name="market-symbol"]').content;
function Clock() {
  const [now,setNow] = useState(() => new Date());
  useEffect(() => {
    const timer = setInterval(() => setNow(new Date()), 30);
    return () => clearInterval(timer);
  }, []);
  const stamp = now.toISOString();
  return <div className="clock"><small>UTC CLOCK</small><time dateTime={stamp}>{stamp.slice(11,19)}<em>:{stamp.slice(20,22)}</em></time><span>{now.toLocaleDateString('en-GB',{weekday:'short',day:'2-digit',month:'short',year:'numeric',timeZone:'UTC'})}</span></div>;
}

function Dashboard({data}) {
  const bars = data?.bars || empty;
  const visible = useVisibleMinutes(bars);
  const windows = (data?.windows || empty).filter(w => visible.length && w.minute <= visible.at(-1).minute);
  return <>
    <Chart metric="ohlc" rows={visible}/>
    <WindowExplorer members={data?.members || empty} gold={data?.gold || empty} warning={data?.goldWarning}/>
    <div className="pair"><Chart metric="trade_count" rows={visible}/><Chart metric="vwap" rows={visible}/>
    <Chart metric="mean" rows={windows}/><Chart metric="weighted" rows={windows}/></div>
    <Records title="Silver trades" cols={silver} rows={data?.silver || empty} empty="Waiting for committed Silver trades."/>
    <Records title="Gold rolling windows" cols={gold} rows={data?.gold || empty} empty={data?.goldWarning || 'Waiting for committed ten-trade windows.'}/>
  </>;
}
function App() {
  const {data,error,progress} = useSnapshot();
  const latest = data?.gold?.[0];
  const price = Number(latest?.vwap);
  const hasVWAP = latest?.vwap != null && latest.vwap !== '' && Number.isFinite(price);
  return <main>
    <header>
      <div className="instrument">
        <p className="masthead">Market Pulse</p>
        <h1>{symbol}</h1>
        <p className="header-note">Trade prices and volume, minute by minute.</p>
      </div>
      <div className="quote">
        <p className="metric-label">10-trade VWAP</p>
        <div className="quote-price">{hasVWAP ? price.toFixed(5) : '—'} {hasVWAP && <small>USD</small>}</div>
        <p className="header-note">{hasVWAP
          ? 'Window ending ' + latest.event_time_raw.slice(0, 19).replace('T', ' ') + ' UTC'
          : data?.goldWarning ? 'Gold data unavailable.' : 'Waiting for a trading window.'}</p>
      </div>
      <Clock/>
    </header>
    <div className="status"><span><b className={error?'warn':''}/> {error?'Refresh failed':progress || (data?'Connected to Delta':'Connecting to Delta…')}</span>
      <span>Refresh every 60s{data && ' · Last read '+data.checked.slice(11,19)+' UTC'}</span></div>
    {error && <p role="alert">{error} {data?'Showing the last successful read.':''}</p>}
    <Dashboard data={data}/>
  </main>;
}
createRoot(document.getElementById('root')).render(<App/>);

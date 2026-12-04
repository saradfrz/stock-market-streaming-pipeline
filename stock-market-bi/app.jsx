import React, {useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
import * as echarts from 'echarts';
import './style.css';

function useSnapshot() {
  const [data, setData] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    const abort = new AbortController();
    let busy = false;
    async function poll() {
      if (busy) return;
      busy = true;
      try {
        const response = await fetch('/api/snapshot', {signal: abort.signal, cache:'no-store'});
        const body = await response.json();
        if (!response.ok) throw Error(body.error || 'Refresh failed');
        setData(body); setError('');
      } catch (e) { if (!abort.signal.aborted) setError(e.message); }
      finally { busy = false; }
    }
    poll();
    const timer = setInterval(poll, 60000);
    return () => { clearInterval(timer); abort.abort(); };
  }, []);
  return {data, error};
}

const chartLabels = {ohlc:'OHLC price', trade_count:'Trade count', vwap:'Volume-weighted average price'};
function Chart({bars, metric}) {
  const el = useRef(null);
  useEffect(() => {
    if (!bars.length) return;
    const chart = echarts.init(el.current, null, {renderer:'canvas'});
    const candle = metric === 'ohlc';
    const counts = metric === 'trade_count';
    const series = candle ? {
      type:'candlestick', data:bars.map(b => [b.open,b.close,b.low,b.high].map(Number)),
      itemStyle:{color:'#167b66',borderColor:'#167b66',color0:'#bb523c',borderColor0:'#bb523c'}
    } : {type:counts?'bar':'line', data:bars.map(b => Number(b[metric])), color:counts?'#647aa4':'#a45b26',
      barMaxWidth:28, symbolSize:6};
    chart.setOption({
      animation:false, aria:{enabled:true}, tooltip:{trigger:'axis',confine:true},
      grid:{left:75,right:18,top:16,bottom:32},
      xAxis:{type:'category',data:bars.map(b=>b.minute),axisLabel:{formatter:s=>s.slice(11,16),hideOverlap:true}},
      yAxis:{type:'value',scale:!counts,min:counts?0:undefined,minInterval:counts?1:undefined,
        splitLine:{lineStyle:{color:'#e5e9e7'}}},
      series:[{...series, name:chartLabels[metric]}]
    });
    const observer = new ResizeObserver(()=>chart.resize());
    observer.observe(el.current);
    return () => {observer.disconnect(); chart.dispose();};
  }, [bars, metric]);
  return <section className="panel"><h2>{chartLabels[metric]} <small>{metric==='trade_count'?'trades':'USD'} · per UTC minute</small></h2>
    {bars.length ? <div className="plot" ref={el} aria-label={chartLabels[metric]}/> : <p className="empty">Waiting for Silver trades.</p>}</section>;
}

const silver = [['event_time_raw','Event time (UTC)'],['symbol','Symbol'],['exchange','Exchange'],['id','Trade ID'],['price','Price'],['size','Shares'],['tape','Tape']];
const gold = [['event_time_raw','Window end (UTC)'],['window_start','Window start (UTC)'],['id','Trade ID'],['exchange','Exchange'],['trade_count','Trades'],['mean_10','Mean price'],['open','Open'],['high','High'],['low','Low'],['close','Close']];
function Records({title,cols,rows,empty}) {
  return <section className="panel"><h2>{title} <small>latest {rows.length} · up to 100</small></h2>
    <div className="scroll"><table><thead><tr>{cols.map(([k,label])=><th key={k}>{label}</th>)}</tr></thead>
    <tbody>{rows.map(r=><tr key={JSON.stringify([r.symbol,r.event_time_raw,r.exchange,r.id])}>{cols.map(([k])=><td key={k}>{r[k]??'—'}</td>)}</tr>)}</tbody></table></div>
    {!rows.length && <p className="empty">{empty}</p>}</section>;
}

const blank = [];
function App() {
  const {data,error} = useSnapshot();
  const bars = data?.bars || blank;
  return <main><header><h1>{data?.symbol || 'Stock'} market monitor</h1><span>Refresh · 60 seconds</span></header>
    <div className="status" aria-live="polite">{data?.run ? <>Run <code>{data.run}</code></> : data?'Waiting for a session with published trades.':'Connecting to Azure Delta…'}
    {data && <span>Last successful read · {new Date(data.checked).toISOString().slice(11,19)} UTC</span>}</div>
    {error && <p role="alert">{error} {data?'Showing the last successful read.':''}</p>}
    <Chart metric="ohlc" bars={bars}/><div className="pair"><Chart metric="trade_count" bars={bars}/><Chart metric="vwap" bars={bars}/></div>
    <Records title="Silver trades" cols={silver} rows={data?.silver || blank} empty="No committed Silver trades for this session yet."/>
    <Records title="Gold rolling ten-trade windows" cols={gold} rows={data?.gold || blank} empty={data?.goldWarning || 'No matching ten-trade windows in the committed Gold table yet.'}/>
    </main>;
}
createRoot(document.getElementById('root')).render(<App/>);

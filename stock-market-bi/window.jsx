import React, {useEffect,useLayoutEffect,useMemo,useRef,useState} from 'react';

const length = 10, pitch = 52, left = 26;
const usd = n => n == null ? '—' : n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:5});
const clock = r => r.event_time_raw.slice(11).replace(/Z$/,'');
const tradeLabel = r => r ? `#${r.id} · ${clock(r)} UTC · ${r.size} shares` : 'First complete window';
function averages(rows) {
  const shares = rows.reduce((s,r)=>s+Number(r.size),0);
  return {mean:rows.reduce((s,r)=>s+Number(r.price),0)/rows.length,
    weighted:shares ? rows.reduce((s,r)=>s+Number(r.price)*Number(r.size),0)/shares : null};
}

export function WindowExplorer({silver}) {
  const latest = useMemo(()=>[...silver].reverse(),[silver]);
  const [sample,setSample] = useState(null);
  const [index,setIndex] = useState(length-1);
  const [playing,setPlaying] = useState(false);
  const rows = sample || latest;
  const end = sample ? index : rows.length-1;
  const start = end-length+1;
  const viewport = useRef(null);
  function select(i) {
    setPlaying(false); setSample(rows); setIndex(i);
  }
  function play() {
    if(playing){setPlaying(false); return;}
    setSample(rows); setIndex(end===rows.length-1 ? length-1 : end); setPlaying(true);
  }
  useEffect(()=>{
    if(!playing) return;
    if(end>=rows.length-1){setPlaying(false); return;}
    const timer=setTimeout(()=>setIndex(end+1),750);
    return ()=>clearTimeout(timer);
  },[playing,end,rows.length]);
  useLayoutEffect(()=>{
    const el=viewport.current;
    if(!el || start<0) return;
    const a=start*pitch, b=(end+1)*pitch;
    if(b>el.scrollLeft+el.clientWidth) el.scrollLeft=b-el.clientWidth;
    else if(a<el.scrollLeft) el.scrollLeft=a;
  },[rows,end,start]);
  if(rows.length<length) return <section className="panel"><h2>Sliding trade window</h2><p className="empty">Waiting for ten committed Silver trades ({rows.length}/10).</p></section>;
  const points=rows.map(r=>Number(r.price));
  const low=Math.min(...points), range=Math.max(...points)-low;
  const y=p=>range ? 132-92*(p-low)/range : 85;
  const x=i=>left+i*pitch;
  const {mean,weighted}=averages(rows.slice(start,end+1));
  return <section className="panel explorer">
    <div className="cardhead"><div><p className="sub">Last 10 trades · weighted by shares</p><h2>Sliding trade window</h2></div>
      <div className="value">{usd(weighted)} <small>USD · weighted mean</small></div></div>
    <p className="explainer">Each dot is one trade, in event-time order. The shaded band moves one trade per step. Dot size reflects shares.</p>
    <div className="window-controls">
      <button onClick={()=>select(end-1)} disabled={start===0}>Previous</button>
      <button className="play" onClick={play} disabled={rows.length===length}>{playing?'Pause':'Play'}</button>
      <button onClick={()=>select(end+1)} disabled={end===rows.length-1}>Next</button>
      <input aria-label="Window ending trade" type="range" min={length-1} max={rows.length-1} value={end} onChange={e=>select(Number(e.target.value))}/>
      <button disabled={!sample} onClick={()=>{setPlaying(false);setSample(null);}}>Follow latest</button>
    </div>
    <div ref={viewport} className="window-plot" tabIndex="0" aria-label="Trade prices and highlighted ten-trade window">
      <svg height="190" width={rows.length*pitch} role="img" aria-label={`Window covers trades ${start+1} through ${end+1}`}>
        <rect className="band" x={start*pitch} y="8" width={length*pitch} height="150" rx="8" fill="#e2edf9" stroke="#799bc3"/>
        <polyline points={points.map((p,i)=>x(i)+','+y(p)).join(' ')} fill="none" stroke="#aebfd0" strokeWidth="1.5"/>
        {weighted!=null && <line x1={start*pitch} x2={(end+1)*pitch} y1={y(weighted)} y2={y(weighted)} stroke="#12736b" strokeWidth="2" strokeDasharray="6 4"/>}
        {rows.map((r,i)=><g key={i}>
          <circle cx={x(i)} cy={y(points[i])} r={Math.min(10,3+Math.log1p(Number(r.size)))} fill={i===end?'#12736b':i===start-1?'#b85a2e':i>=start&&i<end?'#426ca6':'#bbc5d1'}>
            <title>{tradeLabel(r)} · USD {usd(points[i])}</title></circle>
          {i===end||i===start-1?<text x={x(i)} y="26" textAnchor="middle">{i===end?'IN':'OUT'}</text>:null}
          <text x={x(i)} y="177" textAnchor="middle">{clock(r).slice(0,8)}</text>
        </g>)}
      </svg>
    </div>
    <div className="window-info"><div>Window start · UTC<strong>{rows[start].event_time_raw}</strong></div>
      <div>Window end · UTC<strong>{rows[end].event_time_raw}</strong></div>
      <div>Arithmetic mean<strong>USD {usd(mean)}</strong></div></div>
    <div className="window-info"><div>Leaving<strong>{tradeLabel(rows[start-1])}</strong></div><div>Entering<strong>{tradeLabel(rows[end])}</strong></div>
      <div>Window position<strong>{start+1}–{end+1} of {rows.length} recent trades</strong></div></div>
  </section>;
}

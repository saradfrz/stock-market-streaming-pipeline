import React, {useEffect,useLayoutEffect,useMemo,useRef,useState} from 'react';

const length = 10, pitch = 52, left = 26;
const usd = n => n == null ? '—' : n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:5});
const clock = r => r.event_time_raw.slice(11).replace(/Z$/,'');
const tradeLabel = r => r ? `#${r.id} · ${clock(r)} UTC · ${r.size} shares` : 'First complete window';
export function WindowExplorer({members,gold,warning}) {
  const latest = useMemo(()=>{
    const positions = new Map(members.map((r,i)=>[JSON.stringify([r.event_time_raw,r.exchange,r.id]),i]));
    const windows = [...gold].reverse().flatMap(row=>{
      const indices = JSON.parse(row.window_keys).map(key=>positions.get(JSON.stringify(key)));
      if(indices.length!==length || !indices.every((v,i)=>v!==undefined && v===indices[0]+i)) return [];
      return [{row,start:indices[0],end:indices.at(-1)}];
    });
    return {rows:members,windows};
  },[members,gold]);
  const [sample,setSample] = useState(null);
  const [index,setIndex] = useState(0);
  const [playing,setPlaying] = useState(false);
  const {rows,windows} = sample || latest;
  const position = sample ? index : windows.length-1;
  const selected = windows[position];
  const {start,end} = selected || {};
  const previous = windows[position-1];
  const leaving = previous?.end===end-1 ? rows[start-1] : null;
  const viewport = useRef(null);
  function select(i) {
    setPlaying(false); setSample(sample || latest); setIndex(i);
  }
  function play() {
    if(playing){setPlaying(false); return;}
    setSample(sample || latest); setIndex(position===windows.length-1 ? 0 : position); setPlaying(true);
  }
  useEffect(()=>{
    if(!playing) return;
    if(position>=windows.length-1){setPlaying(false); return;}
    const timer=setTimeout(()=>setIndex(position+1),750);
    return ()=>clearTimeout(timer);
  },[playing,position,windows.length]);
  useLayoutEffect(()=>{
    const el=viewport.current;
    if(!el || start==null) return;
    const a=start*pitch, b=(end+1)*pitch;
    if(b>el.scrollLeft+el.clientWidth) el.scrollLeft=b-el.clientWidth;
    else if(a<el.scrollLeft) el.scrollLeft=a;
  },[rows,end,start]);
  if(!selected) return <section className="panel"><h2>Sliding trade window</h2><p className="empty">{warning || 'Waiting for a committed Gold window and its ten Silver trades.'}</p></section>;
  const points=rows.map(r=>Number(r.price));
  const low=Math.min(...points), range=Math.max(...points)-low;
  const y=p=>range ? 132-92*(p-low)/range : 85;
  const x=i=>left+i*pitch;
  const {mean,weighted}={mean:Number(selected.row.mean_10),weighted:Number(selected.row.vwap)};
  return <section className="panel explorer">
    <div className="cardhead"><div><p className="sub">Last 10 trades · weighted by shares</p><h2>Sliding trade window</h2></div>
      <div className="value">{usd(weighted)} <small>USD · Gold VWAP</small></div></div>
    <p className="explainer">Each dot is one trade from Silver, in event-time order. The shaded band is a sliding window from Gold, calculated by Spark. Dot size reflects shares.</p>
    <div className="window-controls">
      <button onClick={()=>select(position-1)} disabled={position===0}>Previous</button>
      <button className="play" onClick={play} disabled={windows.length<2}>{playing?'Pause':'Play'}</button>
      <button onClick={()=>select(position+1)} disabled={position===windows.length-1}>Next</button>
      <input aria-label="Window ending trade" type="range" min={0} max={windows.length-1} value={position} onChange={e=>select(Number(e.target.value))}/>
      <button disabled={!sample} onClick={()=>{setPlaying(false);setSample(null);}}>Follow latest</button>
    </div>
    <div ref={viewport} className="window-plot" tabIndex="0" aria-label="Trade prices and highlighted ten-trade window">
      <svg height="190" width={rows.length*pitch} role="img" aria-label={`Window covers trades ${start+1} through ${end+1}`}>
        <rect className="band" x={start*pitch} y="8" width={length*pitch} height="150" rx="8" fill="#e2edf9" stroke="#799bc3"/>
        <polyline points={points.map((p,i)=>x(i)+','+y(p)).join(' ')} fill="none" stroke="#aebfd0" strokeWidth="1.5"/>
        {weighted!=null && <line x1={start*pitch} x2={(end+1)*pitch} y1={y(weighted)} y2={y(weighted)} stroke="#12736b" strokeWidth="2" strokeDasharray="6 4"/>}
        {rows.map((r,i)=><g key={i}>
          <circle cx={x(i)} cy={y(points[i])} r={Math.min(10,3+Math.log1p(Number(r.size)))} fill={i===end?'#12736b':leaving && i===start-1?'#b85a2e':i>=start&&i<end?'#426ca6':'#bbc5d1'}>
            <title>{tradeLabel(r)} · USD {usd(points[i])}</title></circle>
          {i===end||leaving && i===start-1?<text x={x(i)} y="26" textAnchor="middle">{i===end?'IN':'OUT'}</text>:null}
          <text x={x(i)} y="177" textAnchor="middle">{clock(r).slice(0,8)}</text>
        </g>)}
      </svg>
    </div>
    <div className="window-info"><div>Window start · UTC<strong>{rows[start].event_time_raw}</strong></div>
      <div>Window end · UTC<strong>{rows[end].event_time_raw}</strong></div>
      <div>Arithmetic mean<strong>USD {usd(mean)}</strong></div></div>
    <div className="window-info"><div>Leaving<strong>{leaving ? tradeLabel(leaving) : '—'}</strong></div><div>Entering<strong>{tradeLabel(rows[end])}</strong></div>
      <div>Window position<strong>{start+1}–{end+1} of {rows.length} recent trades</strong></div></div>
  </section>;
}

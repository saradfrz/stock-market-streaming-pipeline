import React, {useEffect,useLayoutEffect,useRef,useState} from 'react';

const metrics = {
  ohlc:['Price action','One-minute candles','USD','#315cb6'],
  trade_count:['Trade count','Trades per minute','Trades','#4668bb'],
  vwap:['Minute VWAP','Volume-weighted price per minute','USD','#387d81'],
  mean:['Rolling mean','Last 10 trades · sampled each minute','USD','#6863a9'],
  weighted:['Rolling VWAP','Last 10 trades · weighted by shares','USD','#257678']
};
const step = 76, top = 18, bottom = 158, height = 186;
const format = n => Number(n).toLocaleString('en-US',{maximumFractionDigits:5});
export function useVisibleMinutes(rows) {
  const [count,setCount] = useState(0);
  useEffect(() => {
    if (count === rows.length) return;
    const timer = setTimeout(() => setCount(n => Math.min(n+1,rows.length)),180);
    return () => clearTimeout(timer);
  },[count,rows.length]);
  return rows.slice(0,count);
}

export function Chart({metric,rows}) {
  const [title,subtitle,unit,color] = metrics[metric];
  const candle = metric==='ohlc', counts = metric==='trade_count', rolling = metric==='mean'||metric==='weighted';
  const viewport = useRef(null), follow = useRef(true);
  const [selected,setSelected] = useState(null);
  const active = rows.find(r=>r.minute===selected) || rows.at(-1);
  useLayoutEffect(() => {
    if(follow.current && viewport.current) viewport.current.scrollLeft=viewport.current.scrollWidth;
  },[rows.length]);
  const values = rows.flatMap(r => candle?[r.low,r.high]:[r[metric]]).filter(v=>v!=null).map(Number);
  const lo = values.length ? Math.min(...values) : 0;
  const hi = values.length ? Math.max(...values) : 1;
  const pad = Math.max((hi-lo)*0.12, Math.abs(hi)*0.00005,0.0001);
  const min = counts?0:lo-pad, max = counts?Math.max(1,Math.ceil(hi*1.08)):hi+pad;
  const y = value => bottom-(Number(value)-min)/(max-min)*(bottom-top);
  const x = i => (i+0.5)*step;
  const price = value => value==null?'—':format(value);
  const ticks = [max,(min+max)/2,min];
  const paths = [];
  let path='';
  if (!candle && !counts) rows.forEach((r,i)=>{
    if(r[metric]==null){if(path) paths.push(path); path='';}
    else path+=(path?' L':'M')+x(i)+' '+y(r[metric]);
  });
  if(path) paths.push(path);
  const headline = candle ? active?.close : active?.[metric];
  return <section className={'panel chart '+(candle?'wide':'')} style={{'--accent':color}}>
    <div className="cardhead"><div><p className="sub">{subtitle}</p><h2>{title}</h2></div>
      <div className="value">
          {headline == null ? '—' : Number(headline).toLocaleString('en-US', {
            minimumFractionDigits: counts ? 0 : 5,
            maximumFractionDigits: counts ? 0 : 5,
          })} <small>{unit}</small>
        </div>
      </div>
    {candle && (<p className="explainer">Price action reads trades from Silver, DuckDB SQL calculates each one-minute OHLC candle, and browser JavaScript draws it.</p>)}
    <div className="plotframe">
      <div className="axis" aria-hidden="true">{rows.length>0 && ticks.map((t,i)=><span key={i} style={{top:y(t)}}>{counts?format(Math.round(t)):format(Number(t.toFixed(3)))}</span>)}</div>
      <div className="viewport" ref={viewport} tabIndex="0" aria-label={title+' timeline'} onScroll={e=>{
        const el=e.currentTarget; follow.current=el.scrollWidth-el.clientWidth-el.scrollLeft<4;
      }}>
        <svg role="group" aria-label={title} height={height} style={{width:Math.max(step,rows.length*step),minWidth:'100%'}}>
          {ticks.map((t,i)=><line key={i} x1="0" x2="100%" y1={y(t)} y2={y(t)} stroke="#e3e8ef" strokeDasharray="3 4"/>)}
          {paths.map((p,i)=><path key={i} d={p} fill="none" stroke={color} strokeWidth="2.5"/>)}
          {rows.map((r,i)=>{
            const px=x(i), c=Number(r.close)>=Number(r.open)?'#317d76':'#ba5961';
            return <g key={r.minute} tabIndex="0" role="button" aria-label={title+' '+r.minute+' '+price(candle?r.close:r[metric])}
              onPointerEnter={()=>setSelected(r.minute)} onClick={()=>setSelected(r.minute)} onFocus={()=>setSelected(r.minute)}>
              <rect x={px-step/2} y="0" width={step} height={height} fill="transparent"/>
              {candle?<><line x1={px} x2={px} y1={y(r.high)} y2={y(r.low)} stroke={c}/><rect x={px-7} y={Math.min(y(r.open),y(r.close))} width="14" height={Math.max(2,Math.abs(y(r.open)-y(r.close)))} fill={c}/></>:
                counts?<rect x={px-9} y={y(r[metric])} width="18" height={bottom-y(r[metric])} rx="3" fill={color}/>:
                r[metric]!=null?<circle cx={px} cy={y(r[metric])} r={active===r?4.5:3} fill={color}/>:null}
              <text x={px} y="179" textAnchor="middle">{r.minute.slice(11,16)}</text>
            </g>;
          })}
        </svg>
      </div>
      {!rows.length && <p className="waiting">{rolling?'Waiting for committed Gold windows.':'Waiting for committed trades.'}</p>}
    </div>
    <div className="detail">{active?rolling?<><span>Window starts <strong>{active.window_start.replace('T',' ')}</strong></span><span>Window ends <strong>{active.window_end.replace('T',' ')}</strong></span></>:
      <><span>{active.minute.slice(0,10)} · {active.minute.slice(11,16)} UTC</span>{candle && <span>{['open','high','low','close'].map(k=>k[0].toUpperCase()+' '+price(active[k])).join('   ·   ')}</span>}</>:
      <span>Observation time · UTC</span>}</div>
  </section>;
}

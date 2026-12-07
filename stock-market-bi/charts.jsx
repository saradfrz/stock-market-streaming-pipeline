import React, {useLayoutEffect,useRef,useState} from 'react';

const metrics = {
  ohlc:['Price action','OHLC · 60-second sliding windows','USD','#315cb6'],
  trade_count:['Trade count','Trades per 60-second window','Trades','#4668bb'],
  volume:['Volume','Shares per 60-second window','Shares','#387d81'],
  mean_price:['Mean price','60-second event-time windows · 15-second slide','USD','#6863a9'],
  vwap:['VWAP','60-second event-time windows · 15-second slide','USD','#257678']
};
const step = 76, top = 18, bottom = 158, height = 186;
const format = n => Number(n).toLocaleString('en-US',{maximumFractionDigits:5});
export function Chart({metric,rows}) {
  const [title,subtitle,unit,color] = metrics[metric];
  const candle = metric==='ohlc', counts = ['trade_count','volume'].includes(metric);
  const viewport = useRef(null), follow = useRef(true);
  const [selected,setSelected] = useState(null);
  const active = rows.find(r=>r.window_end===selected) || rows.at(-1);
  useLayoutEffect(() => {
    if(follow.current && viewport.current) viewport.current.scrollLeft=viewport.current.scrollWidth;
  },[rows.length, rows.at(-1)?.window_end]);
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
    {candle && (<p className="explainer">Spark calculates each overlapping OHLC window in Gold. DuckDB reads the committed metrics; React draws them. Windows can overlap and change as trades arrive.</p>)}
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
            return <g key={r.window_end} tabIndex="0" role="button" aria-label={title+' '+r.window_end+' '+price(candle?r.close:r[metric])}
              onPointerEnter={()=>setSelected(r.window_end)} onClick={()=>setSelected(r.window_end)} onFocus={()=>setSelected(r.window_end)}>
              <rect x={px-step/2} y="0" width={step} height={height} fill="transparent"/>
              {candle?<><line x1={px} x2={px} y1={y(r.high)} y2={y(r.low)} stroke={c}/><rect x={px-7} y={Math.min(y(r.open),y(r.close))} width="14" height={Math.max(2,Math.abs(y(r.open)-y(r.close)))} fill={c}/></>:
                counts?<rect x={px-9} y={y(r[metric])} width="18" height={bottom-y(r[metric])} rx="3" fill={color}/>:
                r[metric]!=null?<circle cx={px} cy={y(r[metric])} r={active===r?4.5:3} fill={color}/>:null}
              <text x={px} y="179" textAnchor="middle">{r.window_end.slice(11,19)}</text>
            </g>;
          })}
        </svg>
      </div>
      {!rows.length && <p className="waiting">Waiting for committed Gold windows.</p>}
    </div>
    <div className="detail">{active?<><span>Window starts <strong>{active.window_start.replace('T',' ')}</strong></span><span>Window ends <strong>{active.window_end.replace('T',' ')}</strong></span>{candle && <span>{['open','high','low','close'].map(k=>k[0].toUpperCase()+' '+price(active[k])).join(' · ')}</span>}</>:<span>Event time · UTC</span>}</div>
  </section>;
}

const Stream=CFG.api?Live:Mock; // backend (live.js) by default; open the page with ?demo for the built-in mock data

/* ---------- UI ---------- */
const $=(s,e=document)=>e.querySelector(s);
const ic=(k,c='')=>`<svg class="ic ${c}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">${T[k].i}</svg>`;
const T={
  speeding:{n:'Speeding',i:'<path d="M13 2 4 14h7l-1 8 9-12h-7z"/>'},
  idle:{n:'Idling',i:'<path d="M8 5v14M16 5v14"/>'},
  route:{n:'Off route',i:'<path d="M12 21s7-6.2 7-11.5a7 7 0 0 0-14 0C5 14.800 12 21 12 21z"/><circle cx="12" cy="9.500" r="2.500"/>'},
  fuel:{n:'Low fuel',i:'<path d="M12 3s6 6.5 6 11a6 6 0 0 1-12 0c0-4.5 6-11 6-11z"/>'},
  delay:{n:'Running late',i:'<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>'}};
const S={veh:{},alerts:new Map(),sel:null,focus:false,idle:0,asg:new Map(),pt:'alerts',pick:null,raised:{},q:'',view:'overview',vd:null,ev:[],evAll:false};
/* activity log: shown on Vehicle details and in Recent activity on Overview (S.log is the alert history used by Alert Center) */
const logEv=(vid,text,tag)=>{S.ev.unshift({ts:Date.now(),vid,text,tag});if(S.ev.length>400)S.ev.length=400;if(S.view==='overview')recent()};
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
/* rewrite a list only when it changed, and keep keyboard focus on the same item */
const HTML=new WeakMap();
function setHTML(el,h){
  if(HTML.get(el)===h)return;HTML.set(el,h);
  const pos={};el.querySelectorAll('[data-track]').forEach(t=>pos[t.dataset.track]=t.scrollLeft);
  const f=el.contains(document.activeElement)&&document.activeElement.dataset.key;
  el.innerHTML=h;
  el.querySelectorAll('[data-track]').forEach(t=>{t.scrollLeft=pos[t.dataset.track]||0;watch(t)});   // keep the slide position
  if(f){const n=[...el.querySelectorAll('[data-key]')].find(x=>x.dataset.key===f);if(n)n.focus({preventScroll:true})}
}
/* sliding row of vehicles: swipe, trackpad or the arrow buttons */
const slider=(key,cls,items)=>`<div class="slider"><button class="arr" data-slide="-1" aria-label="Previous vehicles">‹</button><div class="track ${cls}" data-track="${esc(key)}">${items}</div><button class="arr" data-slide="1" aria-label="Next vehicles">›</button></div>`;
/* details panel: with more than 2 vehicles, the arrows open the previous / next one and the row slides along */
const stepper=(key,cls,items,i,n)=>{const b=(d,label,off,ch)=>n>2?`<button class="arr" data-step="${d}" data-key="step:${d}" aria-label="${label} vehicle"${off?' disabled':''}>${ch}</button>`:'';
  return`<div class="slider step">${b(-1,'Previous',i<=0,'‹')}<div class="track ${cls}" data-track="${esc(key)}">${items}</div>${b(1,'Next',i>=n-1,'›')}</div>`};
function arrows(t){
  if(t.parentNode.classList.contains('step'))return;
  if(!t.clientWidth)return;                     // page is hidden
  const max=t.scrollWidth-t.clientWidth,[prev,next]=t.parentNode.querySelectorAll('.arr');
  t.parentNode.classList.toggle('over',max>1);prev.disabled=t.scrollLeft<=1;next.disabled=t.scrollLeft>=max-1;
}
const RO=window.ResizeObserver&&new ResizeObserver(es=>es.forEach(e=>arrows(e.target)));
function watch(t){RO&&RO.observe(t);arrows(t)}
document.addEventListener('scroll',e=>{if(e.target.dataset&&e.target.dataset.track!=null)arrows(e.target)},true);
document.addEventListener('click',e=>{const b=e.target.closest('[data-slide]');if(!b)return;e.stopPropagation();   // don't open the card
  const t=b.parentNode.querySelector('.track');t.scrollBy({left:+b.dataset.slide*t.clientWidth*.9,behavior:'smooth'})},true);
/* Enter / Space on a focused card acts like a click */
document.addEventListener('keydown',e=>{if((e.key==='Enter'||e.key===' ')&&e.target.matches('li[role=button]')){e.preventDefault();e.target.click()}});
const fmt=t=>new Date(t).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'});
const P=(()=>{const d={name:'Alex Morgan',email:'alex@example.com',phone:'+91 00000 00000',prefs:{speeding:true,idle:true,geofence:true,delay:true}};try{return{...d,...JSON.parse(localStorage.getItem('fp-profile')||'{}')}}catch(e){return d}})();
const vis=()=>[...S.alerts.values()].filter(a=>P.prefs[a.type]!==false);
const sevOf=id=>{let s='';for(const a of vis())if(a.vid===id){if(a.sev==='high')return'high';s='med'}return s};

// road grid

function stats(){
  const vs=Object.values(S.veh),n=vis().filter(x=>!x.ack).length,p=v=>String(v).padStart(2,'0');
  const act=vs.filter(v=>Number(v.speed)>1).length;     // active = live speed above 1 km/h
  $('#cT').textContent=p(vs.length);$('#cA').textContent=p(act);
  $('#cI').textContent=p(vs.length-act);$('#cL').textContent=p(n);
  $('#nveh').textContent=vs.length+' vehicles';$('#upd').textContent='Last update '+fmt(Date.now());
  const b=$('#badge');b.textContent=n;b.hidden=!n;
}
const alertText=x=>`${S.veh[x.vid]?.name||x.vid} · ${x.detail}`;   // vehicle may not have reported yet
function refreshAlert(x){document.querySelectorAll('[data-al]').forEach(n=>{if(n.dataset.al===x.id)n.textContent=alertText(x)})}
function list(){
  const a=vis().sort((x,y)=>(x.ack-y.ack)||((y.sev==='high')-(x.sev==='high'))||(y.ts-x.ts));
  const html=a.length?a.map(x=>`<li class="al ${x.sev} ${x.ack?'ack':''}" data-v="${esc(x.vid)}" data-key="${esc(x.id)}" tabindex="0" role="button"><span class="ico">${ic(x.type)}</span><div class="tx"><b>${T[x.type].n}</b><span data-al="${esc(x.id)}">${esc(alertText(x))}</span></div><time>${fmt(x.ts)}</time>${x.ack?'':`<button class="ackb" data-ack="${esc(x.id)}" data-key="ack:${esc(x.id)}">Ack</button>`}</li>`).join(''):'<li class="empty">All clear. No vehicles need attention.</li>';
  setHTML($('#list2'),html);
  a.forEach(refreshAlert);
  stats();paint();alertCenter();if(S.view==='vdetail')vdetail();
}
function paint(){mapPaint()}
function detail(){
  const d=$('#detail'),v=S.veh[S.sel];if(!v){d.hidden=true;S.shown='';return}
  /* the assignment being viewed: the one this vehicle is on, or the one it was opened from */
  const va=S.asg.get(S.va),group=v.aid?S.asg.get(v.aid):(va&&va.vids.includes(v.id)?va:null),many=group&&group.vids.length>1;
  const s=sevOf(v.id),as=vis().filter(a=>a.vid===v.id),jb=v.aid&&S.asg.get(v.aid),un=jb&&jb.units&&jb.units[v.id]||jb,eta=jb?Math.max(0,un.eta):0;
  const wasHidden=d.hidden;if(wasHidden)S.shown='';
  d.hidden=false;d.className=jb||many?'full':'mini';    // on an assignment: full panel; no assignment: small floating card
  const tabs=$('#dtabs');tabs.hidden=!many;
  setHTML(tabs,many?`<small>${esc(group.name||'Assignment')} · vehicle ${group.vids.indexOf(v.id)+1} of ${group.vids.length}</small>${stepper('tabs:'+group.id,'vtabs',group.vids.map(i=>{const x=S.veh[i]||{name:i,plate:''},s=sevOf(i);
    return`<button class="vtab" data-sw="${esc(i)}" data-key="sw:${esc(i)}" aria-pressed="${i===v.id}"><b>${s?`<i class="dotm ${s}" title="Needs attention"></i>`:''}${esc(x.name)}</b><span>${esc(x.plate)}</span></button>`}).join(''),group.vids.indexOf(v.id),group.vids.length)}`:'');
  const shown=many?group.id+'/'+v.id:'';
  if(shown!==S.shown){const on=tabs.querySelector('[aria-pressed=true]');
    if(!on)S.shown=shown;
    else if(on.parentNode.clientWidth){S.shown=shown;const t=on.parentNode;arrows(t);const l=on.offsetLeft;       // bring the selected vehicle into view (arrows first: they change the width)
      if(l<t.scrollLeft||l+on.offsetWidth>t.scrollLeft+t.clientWidth)t.scrollLeft=l;arrows(t)}}
  const cell=(l,x,w)=>`<div${w?' class="wide"':''}><small>${l}</small><b>${x}</b></div>`;
  const cells=jb?[cell('Speed',Math.round(v.speed)+' km/h'),cell('Fuel',Math.round(v.fuel)+'% · '+esc(v.fuelType)),cell('Load',esc(v.load+' / '+v.cap)+' kg'),cell('Behind ETA',Math.round(v.delay)+' min'),
      cell('Time to destination',eta<1?'< 1 min':Math.round(eta)+' min'),cell('Arrives at',fmt(Date.now()+eta*60000)),cell('Distance left',(jb.dist*(1-un.progress)/1000).toFixed(1)+' km'),cell('Trip progress',Math.round(un.progress*100)+'%'),
      cell('Odometer',Math.round(v.odo).toLocaleString()+' km'),cell('Status',esc(v.status)),cell('Destination',esc(short(jb.end.name)),1)]
    :[cell('Speed',Math.round(v.speed)+' km/h'),cell('Fuel',Math.round(v.fuel)+'% · '+esc(v.fuelType)),cell('Capacity',esc(v.cap)+' kg'),cell('Odometer',Math.round(v.odo).toLocaleString()+' km'),cell('Status',esc(v.status)),cell('Last update',fmt(v.ts||Date.now()))];
  setHTML($('#dbody'),`<div class="dh"><div><h3>${esc(v.name)}</h3><p>${esc(v.plate)} · ${esc(v.model)} · ${esc(v.driver)}</p></div><span class="pill ${s}">${s?'Needs attention':esc(v.status)}</span><button class="x" id="close" data-key="close" aria-label="Close">×</button></div>
  <div class="grid4">${cells.join('')}</div>
  ${as.length?`<div class="chips">${as.map(a=>`<span class="${a.sev}">${ic(a.type)}${T[a.type].n}</span>`).join('')}</div>`:''}
  <a class="call" data-key="call" href="tel:${esc(String(v.phone||'').replace(/\s/g,''))}">Call driver</a>`);
}
function select(id,aid){if(!id)S.va=null;else if(aid!==undefined)S.va=aid;S.sel=id;detail();paint();setTimeout(()=>{detail();M.invalidateSize();if(id&&S.veh[id])M.panTo([S.veh[id].lat,S.veh[id].lon])},60)}

const H={
  telemetry(t){const first=!S.veh[t.id];S.veh[t.id]=t;if(first)vis().filter(a=>a.vid===t.id).forEach(refreshAlert);if(t.speed===0&&t.aid)S.idle+=1/60;mapVeh(t);stats();tick();if(S.sel===t.id)detail()},
  assignment(m){const a=S.asg.get(m.id);if(!a)return;
    a.units=a.units||{};if(m.status==='Completed'&&(!a.units[m.vid]||a.units[m.vid].status!=='Completed'))logEv(m.vid,'Completed '+(a.name||'assignment'),'info');
    a.units[m.vid]={progress:m.progress,eta:m.eta,status:m.status};
    const u=a.vids.map(i=>a.units[i]).filter(Boolean);
    a.progress=u.reduce((s,x)=>s+x.progress,0)/a.vids.length;a.eta=Math.max(0,...u.map(x=>x.eta));
    a.status=u.length===a.vids.length&&u.every(x=>x.status==='Completed')?'Completed':'In progress';
    if(a.status==='Completed')dropRoute(a.id);tick()},
  alert(a){
    if(S.done.has(a.id)){if(S.done.get(a.id)===a.ts)return;S.done.delete(a.id)}               // already resolved by the dispatcher
    const old=S.alerts.get(a.id);
    if(old&&old.type===a.type&&old.sev===a.sev){old.detail=old.rec.detail=a.detail;refreshAlert(old);   // new reading for an active alert
      if(S.alSel===old.rec.no)alertCenter();return}
    if(!old){S.raised[a.type]=(S.raised[a.type]||0)+1;logEv(a.vid,T[a.type].n+' · '+a.detail,a.sev==='high'?'high':'med')}
    logAlert(a,old);S.alerts.set(a.id,a);list();detail()},
  clear(id){S.done.delete(id);const a=S.alerts.get(id);if(a){closeRec(a.rec,'auto');logEv(a.vid,'Cleared · '+T[a.type].n,'info')}S.alerts.delete(id);list();detail()}
};

const alertClick=async e=>{
  const b=e.target.closest('[data-ack]');
  if(b){const a=S.alerts.get(b.dataset.ack);if(a&&!b.disabled){b.disabled=true;
    try{await ackAlert(a.id);HTML.delete($('#list2'));list()}
    catch(x){b.disabled=false;b.textContent='Retry'}}return}
  const li=e.target.closest('li[data-v]');if(li){select(li.dataset.v);go('live')}
};
$('#list2').addEventListener('click',alertClick);
$('#detail').addEventListener('click',e=>{
  const step=e.target.closest('[data-step]');
  if(step){const g=S.asg.get(S.veh[S.sel]?.aid||S.va),next=g&&g.vids[g.vids.indexOf(S.sel)+Number(step.dataset.step)];
    if(next){S.va=g.id;select(next)}return}
  const sw=e.target.closest('[data-sw]');
  if(sw){S.va=S.va||S.veh[S.sel]?.aid;select(sw.dataset.sw);return}
  if(e.target.id==='close')select(null)});
$('#focus').addEventListener('click',e=>{S.focus=!S.focus;e.currentTarget.setAttribute('aria-pressed',S.focus);paint()});

/* ---------- Profile + theme ---------- */
const init=n=>n.split(' ').filter(Boolean).map(w=>w[0]).slice(0,2).join('').toUpperCase()||'?';
const store=()=>{try{localStorage.setItem('fp-profile',JSON.stringify(P))}catch(e){}}; /* TODO: also save to backend */
const MOON='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>';
const SUN='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>';
function theme(t){document.documentElement.dataset.theme=t;try{localStorage.setItem('fp-theme',t)}catch(e){}$('#theme').innerHTML=t==='dark'?SUN:MOON}
let t0;try{t0=localStorage.getItem('fp-theme')}catch(e){}
theme(t0||(matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light'));
$('#theme').onclick=()=>theme(document.documentElement.dataset.theme==='dark'?'light':'dark');
$('#avatar').textContent=init(P.name);
function profile(){$('#view-settings').innerHTML=`<div class="set"><div class="pt"><span class="ib av big">${esc(init(P.name))}</span><div><h3>${esc(P.name)}</h3><p>Fleet dispatcher</p></div></div><div class="fld"><label>Full name<input id="pn" value="${esc(P.name)}"></label><label>Email<input id="pe" type="email" value="${esc(P.email)}"></label><label>Phone<input id="pp" type="tel" value="${esc(P.phone)}"></label></div><div><h4>Alert types</h4>${Object.keys(T).map(k=>`<button class="prow" data-pref="${k}" aria-pressed="${P.prefs[k]!==false}"><span>${ic(k)}${T[k].n}</span><i class="sw"></i></button>`).join('')}</div><button class="btn" id="psave">Save changes</button><button class="btn ghost" id="pout">Sign out</button></div>`}
$('#view-settings').addEventListener('click',e=>{
  const t=e.target,pr=t.closest('[data-pref]');
  if(pr){const k=pr.dataset.pref;P.prefs[k]=P.prefs[k]===false;pr.setAttribute('aria-pressed',P.prefs[k]);store();list();detail()}
  else if(t.closest('#psave')){P.name=$('#pn').value.trim()||P.name;P.email=$('#pe').value.trim();P.phone=$('#pp').value.trim();store();$('#avatar').textContent=init(P.name);t.textContent='Saved'}
  /* TODO: sign-out on #pout */
});

/* ---------- Pages (left menu) ---------- */
const NAV=[['overview','Overview','<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>'],
 ['live','Live Tracking','<path d="M12 21s7-6.2 7-11.5a7 7 0 0 0-14 0C5 14.8 12 21 12 21z"/><circle cx="12" cy="9.5" r="2.5"/>'],
 ['vehicles','Vehicles','<path d="M3 7h11v9H3zM14 10h4l3 3v3h-7z"/><circle cx="7" cy="17.5" r="1.8"/><circle cx="17" cy="17.5" r="1.8"/>'],
 ['jobs','Assignments','<path d="M9 4h6v3H9z"/><path d="M7 5H5v16h14V5h-2"/><path d="M9 12h6M9 16h4"/>'],
 ['alerts','Alert Center','<path d="M6 17V11a6 6 0 0 1 12 0v6l2 2H4z"/><path d="M10 21h4"/>'],
 ['analytics','Analytics','<path d="M5 20V10M12 20V4M19 20v-7"/>'],
 ['settings','Settings','<path d="M4 7h10M18 7h2M4 17h2M10 17h10"/><circle cx="16" cy="7" r="2"/><circle cx="8" cy="17" r="2"/>']];
const TITLES={overview:'Fleet Overview',live:'Live Tracking',vehicles:'Vehicles',jobs:'Assignments',alerts:'Alert Center',analytics:'Analytics',settings:'Settings',vdetail:'Vehicle details'};
$('#menu').innerHTML=NAV.map(n=>`<button class="mi" data-go="${n[0]}"><svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">${n[2]}</svg>${n[1]}</button>`).join('');
$('#menu').addEventListener('click',e=>{const b=e.target.closest('[data-go]');if(b)go(b.dataset.go)});
function go(v){
  S.view=v;$('#title').textContent=TITLES[v];
  document.querySelectorAll('.view').forEach(e=>e.hidden=e.id!=='view-'+v);
  document.querySelectorAll('.mi').forEach(b=>b.classList.toggle('on',b.dataset.go===(v==='vdetail'?'vehicles':v)));
  if(v==='vdetail')$('main').scrollTop=0;
  if(v==='overview'||v==='live'){$(v==='live'?'#ltmap':'#ovmap').appendChild($('#mapwrap'));setTimeout(()=>M.invalidateSize(),0)}
  if(v==='analytics')analytics();if(v==='vdetail')vdetail();if(v==='settings')profile();if(v==='overview')recent();
}
/* Vehicle details (opened with "More" on a vehicle card) */
const kv=(l,x,c)=>`<div class="kv"><small>${l}</small><b${c?` class="${c}"`:''}>${x}</b></div>`;
const driverId=v=>'DRV-'+String(+String(v.id).replace(/\D/g,'').slice(-3)||0).padStart(3,'0');
const TAGN={high:'HIGH',med:'MEDIUM',info:'INFO'};
function vdetail(){
  const el=$('#view-vdetail'),v=S.veh[S.vd];
  const back='<button class="back" data-back data-key="back">‹ Back to vehicles</button>';
  if(!v){setHTML(el,back+'<p class="empty">Vehicle not found.</p>');return}
  const s=sevOf(v.id),jb=v.aid&&S.asg.get(v.aid),un=jb&&(jb.units&&jb.units[v.id]||jb),eta=jb?Math.max(0,un.eta):0;
  const ev=S.ev.filter(e=>e.vid===v.id).slice(0,8),f=Math.round(v.fuel);
  setHTML(el,`${back}<div class="ph"><div><h2>Vehicle details · ${esc(v.name)}</h2><p>Vehicle identity, driver assignment, delivery destination and latest telemetry</p></div>
    <div class="acts"><button class="btn ghost" data-map data-key="map">View on map</button><a class="btn" data-key="call" href="tel:${esc(String(v.phone||'').replace(/\s/g,''))}">Call driver</a></div></div>
  <div class="dgrid">
   <div class="card"><h3>Vehicle overview</h3><div class="kvs">${kv('Vehicle ID',esc(v.name))}${kv('Registration',`<span class="plate">${esc(v.plate)}</span>`)}${kv('Model',esc(v.model))}${kv('Status',`<span class="pill ${s||(v.aid?'':'mut')}">${s?'Needs attention':esc(v.status)}</span>`)}${kv('Type',esc(v.type))}${kv('Capacity',esc(v.cap)+' kg')}</div></div>
   <div class="card"><h3>Driver details</h3><div class="kvs">${kv('Driver',esc(v.driver))}${kv('Driver ID',driverId(v))}${kv('Contact',esc(v.phone||'—'))}${kv('Shift',v.aid?'On Duty':'Standby',v.aid?'g':'')}</div></div>
   <div class="card"><h3>Assigned route &amp; delivery</h3><div class="kvs">${kv('Assignment',jb?esc(jb.name||'Assignment'):'None')}${kv('Delivery point',jb?esc(short(jb.end.name)):'—')}${kv('Current location',Number.isFinite(v.lat)?v.lat.toFixed(4)+', '+v.lon.toFixed(4):'—')}${kv('Estimated arrival',jb?(eta<1?'< 1 min':fmt(Date.now()+eta*60000)+' · '+Math.round(eta)+' min'):'—')}${kv('Distance left',jb?(jb.dist*(1-un.progress)/1000).toFixed(1)+' km':'—')}${kv('Trip progress',jb?Math.round(un.progress*100)+'%':'—')}</div></div>
   <div class="card"><h3>Fuel &amp; telemetry</h3><div class="kvs">
    <div class="kv fuelrow"><div><small>Fuel level</small><b>${f}%</b></div><div class="trk"><i class="${v.fuel<15?'bad':'ok'}" style="width:${Math.max(0,Math.min(100,v.fuel))}%"></i></div></div>
    ${kv('Fuel type',esc(v.fuelType))}
    ${kv('Fuel consumption',Number.isFinite(v.fuelRateLph)?v.fuelRateLph.toFixed(1)+' L/h':v.fuelType==='Electric'?(Number.isFinite(v.consumption)?v.consumption.toFixed(1):'18.0')+' kWh/100 km':v.fuelType==='CNG'?(Number.isFinite(v.consumption)?v.consumption.toFixed(1):'7.5')+' kg/100 km':(Number.isFinite(v.consumption)?v.consumption.toFixed(1):'10.0')+' km/L')}
    ${kv('Engine temperature',Number.isFinite(v.engineTemp)?v.engineTemp.toFixed(1)+' °C':'—')}
    ${kv('Coolant temperature',Number.isFinite(v.coolantTemp)?v.coolantTemp.toFixed(1)+' °C':'—')}
    ${kv('Engine RPM',Number.isFinite(v.engineRpm)?Math.round(v.engineRpm).toLocaleString()+' rpm':'—')}
    ${kv('Throttle',Number.isFinite(v.throttlePct)?v.throttlePct.toFixed(1)+'%':'—')}
    ${kv('Odometer',Math.round(v.odo).toLocaleString()+' km')}
    ${kv('Trip distance',Number.isFinite(v.tripDistanceKm)?v.tripDistanceKm.toFixed(1)+' km':'—')}
    ${kv('Speed',Math.round(v.speed)+' km/h')}${kv('Heading',Number.isFinite(v.headingDeg)?v.headingDeg.toFixed(1)+'°':'—')}
    ${kv('Altitude',Number.isFinite(v.altitudeM)?v.altitudeM.toFixed(1)+' m':'—')}
    ${kv('Ambient temperature',Number.isFinite(v.ambientTempC)?v.ambientTempC.toFixed(1)+' °C':'—')}
    ${kv('Battery voltage',Number.isFinite(v.batteryVoltage)?v.batteryVoltage.toFixed(2)+' V':'—')}
    ${kv('Ignition',v.ignitionOn===true?'On':v.ignitionOn===false?'Off':'—')}
    ${kv('Front tyre pressure',Number.isFinite(v.tyrePressureFrontPsi)?v.tyrePressureFrontPsi.toFixed(1)+' psi':'—')}
    ${kv('Rear tyre pressure',Number.isFinite(v.tyrePressureRearPsi)?v.tyrePressureRearPsi.toFixed(1)+' psi':'—')}
    ${kv('GPS accuracy',Number.isFinite(v.gpsAccuracyM)?v.gpsAccuracyM.toFixed(1)+' m':'—')}
    ${kv('Load',esc(v.load+' / '+v.cap)+' kg')}${kv('Last update',fmt(v.ts||Date.now()))}
   </div></div>
   <div class="card"><h3>Device &amp; event</h3><div class="kvs">${kv('Device ID',esc(v.deviceId||'—'))}${kv('Asset type',esc(v.assetType||v.type||'—'))}${kv('Event type',esc(v.eventType||'—'))}</div></div>
  </div>
  <div class="card"><h3>Recent alerts &amp; activity</h3>${ev.length?`<ul class="evl">${ev.map(e=>`<li><i class="dot ${e.tag}"></i><time>${fmt(e.ts)}</time><span class="t">${esc(e.text)}</span><span class="tag ${e.tag}">${TAGN[e.tag]}</span></li>`).join('')}</ul>`:'<p class="sub">No alerts or activity yet for this vehicle.</p>'}</div>`);
}
$('#view-vdetail').addEventListener('click',e=>{
  if(e.target.closest('[data-back]'))go('vehicles');
  else if(e.target.closest('[data-map]')){select(S.vd,null);go('live')}
});
const openVehicle=id=>{S.vd=id;go('vdetail')};

/* Recent activity (bottom of Overview): 4 newest events, "See more" shows the rest, "See less" goes back */
const EV_SHORT=4;
function recent(){
  const all=S.ev,rows=S.evAll?all:all.slice(0,EV_SHORT),vn=id=>S.veh[id]?.name||id;
  setHTML($('#evlist'),rows.length?rows.map(e=>`<li><i class="dot ${esc(e.tag)}"></i><time>${fmt(e.ts)}</time><span class="t"><b>${esc(vn(e.vid))}</b> · ${esc(e.text)}</span><span class="tag ${esc(e.tag)}">${TAGN[e.tag]||''}</span></li>`).join(''):'<li class="evnone">No activity yet.</li>');
  const m=$('#evmore'),more=all.length>EV_SHORT;
  m.hidden=!more;if(more){const t=S.evAll?'See less':'See more ('+(all.length-EV_SHORT)+')';if(m.textContent!==t)m.textContent=t;m.setAttribute('aria-expanded',S.evAll)}
}
$('#evmore').addEventListener('click',()=>{S.evAll=!S.evAll;recent()});
$('#avatar').onclick=()=>go('settings');
$('#bell').onclick=()=>go('alerts');
$('#search').addEventListener('input',e=>{S.q=e.target.value.trim().toLowerCase();vlist();if(S.view!=='vehicles')go('vehicles')});

/* ===== live stream: FleetPulse backend (Kafka -> SSE) =====
   Replaces the old `Live` template. Loaded after CFG and before app.js.

   Backend sends raw simulator events (SSE): `snapshot` (array) then `vehicle` (one event).
   This file turns each raw event into the telemetry format the UI expects, and derives
   what the backend does not send: assignment progress / ETA (from GPS vs. the route),
   and alerts (speeding, low fuel, idle, off route, delay).

   If your simulator uses different field names, edit ALIAS below. The first raw event is
   printed to the browser console as "[FleetConnect] first raw event". */
const Live=(()=>{
  const API=String(CFG.api||'').replace(/\/+$/,'');
  const LIM={speed:70,fuel:15,idleSec:60,offRouteM:250,delayMin:5};   // alert thresholds

  /* raw field names to try, in order (top level first, then one level of nested objects) */
  const ALIAS={
    name:['vehicle_name','name'],
    plate:['plate','license_plate','number_plate','registration','registration_number','vehicle_number'],
    model:['make_model','model','vehicle_model'],
    type:['asset_type','vehicle_type'],
    driver:['driver','driver_name'],
    phone:['driver_phone','phone'],
    fuel:['fuel_level_pct','fuel_level','fuel_percent','fuel_pct','fuel_percentage'],
    fuelType:['fuel_type'],
    consumption:['fuel_consumption','consumption'],
    engineTemp:['engine_temp','engine_temperature','engine_temp_c','coolant_temp'],
    odo:['odometer','odometer_km','odo'],
    cap:['capacity','capacity_kg','cap'],
  };

  const ST={};    // vehicle id -> {ema, idleSince, active:{alertId:{detail,ts}}, fuel}
  const ASG={};   // assignment id -> {a, route, v:{vid:{progress,joined,t0,done}}}
  const AID={};   // vehicle id -> assignment id
  const LOAD={};  // vehicle id -> load (kg) for its assignment
  const META={};  // vehicles added from the UI: id -> vehicle
  let H=null,logged=false;

  const isObj=x=>x&&typeof x==='object'&&!Array.isArray(x);
  const num=x=>{const n=typeof x==='string'&&x.trim()!==''?Number(x):x;return typeof n==='number'&&Number.isFinite(n)?n:null};
  function pick(raw,keys){
    for(const k of keys)if(raw[k]!=null&&!isObj(raw[k]))return raw[k];
    for(const g in raw){if(g==='gps'||!isObj(raw[g]))continue;for(const k of keys)if(raw[g][k]!=null&&!isObj(raw[g][k]))return raw[g][k]}
    return null;
  }
  function toMs(t){
    if(t==null||t==='')return Date.now();
    const n=Number(t);if(Number.isFinite(n))return n<1e12?n*1000:n;     // seconds or milliseconds
    const p=Date.parse(t);return Number.isFinite(p)?p:Date.now();
  }
  async function post(path,body){
    const r=await fetch(API+path,{method:'POST',headers:{'Content-Type':'application/json'},body:body===undefined?undefined:JSON.stringify(body)});
    if(!r.ok)throw new Error('Request failed: '+r.status);
    return r;
  }

  /* progress / ETA / delay / off-route for the vehicle's assignment, from its GPS position */
  function track(id,lat,lon,ts,ema){
    const none={aid:null,progress:0,eta:0,delay:0,off:false,done:false};
    const aid=AID[id],g=aid&&ASG[aid];if(!g)return none;
    const r=g.route,vs=g.v[id]=g.v[id]||{progress:0,joined:false,t0:null,done:false};
    let bi=0,bd=Infinity;
    for(let i=0;i<r.pts.length;i++){const d=hv([lat,lon],r.pts[i]);if(d<bd){bd=d;bi=i}}
    if(!vs.joined&&bd<=LIM.offRouteM){vs.joined=true;vs.t0=ts}      // vehicle has reached the route
    if(vs.joined)vs.progress=Math.max(vs.progress,r.cum[bi]/(r.total||1));
    const endD=hv([lat,lon],r.pts[r.pts.length-1]);
    const done=vs.joined&&vs.progress>=.97&&endD<150;
    const spd=Math.max(ema,20)/3.6;                                  // m/s, floor 20 km/h so ETA stays finite
    return{aid,progress:done?1:vs.progress,eta:done?0:r.total*(1-vs.progress)/spd/60,
      delay:vs.joined?Math.max(0,((ts-vs.t0)/1000-(g.a.dur||0)*vs.progress)/60):0,
      off:vs.joined&&bd>LIM.offRouteM,done};
  }

  function evalAlerts(t,st,off,fuelKnown){
    const rules={
      speeding:[t.speed>LIM.speed,'high',`Speed ${t.speed} km/h, limit ${LIM.speed}`],
      idle:[!!t.aid&&t.speed===0&&t.idle*60>=LIM.idleSec,'med','Stopped for over a minute'],
      route:[off,'high','Off the planned route'],
      delay:[t.delay>LIM.delayMin,'med',`Over ${LIM.delayMin} min behind ETA`],
      fuel:[fuelKnown&&t.fuel<LIM.fuel,'high','Fuel low: '+Math.round(t.fuel)+'%']};
    for(const k in rules){
      const id=t.id+':'+k,[on,sev,detail]=rules[k],cur=st.active[id];
      if(on&&(!cur||cur.detail!==detail)){const t0=cur?cur.ts:Date.now();st.active[id]={detail,ts:t0};H.alert({id,vid:t.id,type:k,sev,ts:t0,detail})}
      else if(!on&&cur){delete st.active[id];H.clear(id)}
    }
  }

  function onVehicle(raw){
    if(!H||!isObj(raw)||raw.vehicle_id==null)return;
    if(!logged){logged=true;console.info('[FleetConnect] first raw event',raw)}
    const id=String(raw.vehicle_id),m=META[id]||{},st=ST[id]=ST[id]||{ema:0,idleSince:null,active:{},fuel:null};
    const ts=toMs(raw.event_ts),lat=raw.latitude,lon=raw.longitude;
    const speed=Math.max(0,num(raw.speed_kph)??num(raw.speed_kmh)??num(pick(raw,['speed','speed_kph','speed_kmh']))??0);
    st.ema=st.ema?st.ema*.9+speed*.1:speed;
    st.idleSince=speed>0?null:(st.idleSince??ts);

    const fobj=isObj(raw.fuel)?(raw.fuel.level??raw.fuel.percent??raw.fuel.percentage):null;
    const fnum=num(fobj)??num(pick(raw,ALIAS.fuel))??num(raw.fuel);
    if(fnum!==null)st.fuel=Math.max(0,Math.min(100,fnum));
    const fuelKnown=st.fuel!==null,fuel=fuelKnown?st.fuel:100;       // unknown fuel shows 100% and never alerts

    const k=track(id,lat,lon,ts,st.ema);
    if(k.aid&&k.done){                                               // trip finished: report once, free the vehicle
      const g=ASG[k.aid];g.v[id].done=true;delete AID[id];delete LOAD[id];
      H.assignment({id:k.aid,vid:id,status:'Completed',progress:1,eta:0});
      post('/api/assignments/'+encodeURIComponent(k.aid)+'/complete',{vid:id}).catch(()=>{});
    }
    const aid=k.done?null:k.aid;
    const str=(keys,d)=>{const v=pick(raw,keys);return v==null||v===''?(m[keys[0]]??d):String(v)};
    const t={
      id,name:str(ALIAS.name,m.name||id),plate:String(pick(raw,ALIAS.plate)??m.plate??id),
      model:str(ALIAS.model,'—'),type:str(ALIAS.type,'Vehicle'),driver:str(ALIAS.driver,'—'),phone:str(ALIAS.phone,''),
      fuel,fuelType:str(ALIAS.fuelType,'Diesel'),
      consumption:num(pick(raw,ALIAS.consumption))??0,
      fuelRateLph:num(pick(raw,['fuel_consumption_lph'])),
      engineTemp:num(pick(raw,ALIAS.engineTemp))??0,
      coolantTemp:num(pick(raw,['coolant_temp_c'])),
      engineRpm:num(pick(raw,['engine_rpm'])),
      throttlePct:num(pick(raw,['throttle_position_pct'])),
      headingDeg:num(pick(raw,['heading_deg'])),
      altitudeM:num(pick(raw,['altitude_m'])),
      tripDistanceKm:num(pick(raw,['trip_distance_km'])),
      ignitionOn:pick(raw,['ignition_on']),
      batteryVoltage:num(pick(raw,['battery_voltage'])),
      ambientTempC:num(pick(raw,['ambient_temp_c'])),
      tyrePressureFrontPsi:num(pick(raw,['tyre_pressure_front_psi'])),
      tyrePressureRearPsi:num(pick(raw,['tyre_pressure_rear_psi'])),
      gpsAccuracyM:num(isObj(raw.gps)?raw.gps.accuracy_m:null),
      eventType:raw.event_type??'—',assetType:raw.asset_type??'—',deviceId:raw.device_id??'—',
      load:aid?(LOAD[id]||0):0,cap:num(pick(raw,ALIAS.cap))??m.cap??1000,odo:num(pick(raw,ALIAS.odo))??m.odo??0,
      status:fuelKnown&&fuel<=0?'Out of fuel':aid?'En route':speed>0?'Moving':'Available',
      aid,progress:k.progress,lat,lon,speed,delay:k.delay,
      idle:st.idleSince==null?0:Math.max(0,(ts-st.idleSince)/60000),onRoute:!k.off,ts};
    H.telemetry(t);
    if(aid)H.assignment({id:aid,vid:id,status:'In progress',progress:k.progress,eta:k.eta});
    evalAlerts(t,st,k.off,fuelKnown);
  }

  function register(a){
    ASG[a.id]={a,route:build(a.pts),v:{}};
    a.vids.forEach(i=>{AID[i]=a.id;LOAD[i]=(a.loads&&a.loads[i])||0});
  }

  /* after a page reload: bring back vehicles and assignments the dashboard saved earlier */
  async function restore(){
    try{
      const j=await (await fetch(API+'/api/registry')).json();
      (j.vehicles||[]).forEach(v=>{META[v.id]=v;if(!S.veh[v.id])S.veh[v.id]=v});
      (j.assignments||[]).forEach(a=>{
        register(a);a.status='In progress';a.progress=0;a.eta=Math.round((a.dur||0)/60);
        a.vids=a.pending||a.vids;S.asg.set(a.id,a);drawRoute(a,false);
        if(typeof ASN!=='undefined')ASN=Math.max(ASN,S.asg.size);
      });
      stats();vlist();jlist();
    }catch(e){console.warn('[FleetConnect] could not restore saved state',e)}
  }

  function connect(){
    const es=new EventSource(API+'/api/stream');                      // reconnects by itself if the link drops
    es.addEventListener('snapshot',e=>JSON.parse(e.data).forEach(onVehicle));
    es.addEventListener('vehicle',e=>onVehicle(JSON.parse(e.data)));
    es.onerror=()=>console.warn('[FleetConnect] stream interrupted, retrying…');
  }

  return{
    start(h){H=h;restore().finally(connect)},
    // each call throws if the request fails, so the page can show an error
    async assign(a){await post('/api/assignments',a);register(a)},
    async cancel(id){
      await post('/api/assignments/'+encodeURIComponent(id)+'/cancel');
      const g=ASG[id];
      if(g)g.a.vids.forEach(vid=>{if(AID[vid]===id){delete AID[vid];delete LOAD[vid]}});
      delete ASG[id];
    },
    async addVehicle(o){const v=await (await post('/api/vehicles',o)).json();META[v.id]=v;return v},
    ack(id){return post('/api/alerts/'+encodeURIComponent(id)+'/ack')},
    resolve(id){return post('/api/alerts/'+encodeURIComponent(id)+'/resolve')},
    _test:{onVehicle,register,ST,ASG,AID}
  };
})();

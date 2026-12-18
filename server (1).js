const http=require('http'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const rooms=new Map(),fails=new Map(),MAX=8,HOLD=30000;
const srv=http.createServer((q,r)=>r.end('MAGICSTRAL online'));
const wss=new WebSocketServer({server:srv,maxPayload:4096});
const send=(w,o)=>w&&w.readyState===1&&w.bufferedAmount<65536&&w.send(JSON.stringify(o));
const all=(rm,o,not)=>{for(const p of rm.players.values())if(p.ws!==not)send(p.ws,o)};
const code=()=>{let c;do c=Array.from({length:6},()=>'ABCDEFGHJKMNPQRSTUVWXYZ23456789'[crypto.randomInt(31)]).join('');while(rooms.has(c));return c};
const clean=n=>String(n||'').replace(/[<>\x00-\x1f]|👑|созда\S*/gi,'').trim().slice(0,16)||'Игрок';
const roster=rm=>all(rm,{t:'room',code:rm.code,host:rm.host,mode:rm.mode,open:rm.open,players:[...rm.players.values()].map(p=>({id:p.id,name:p.name,on:!!p.ws}))});
function drop(rm,p){clearTimeout(p.timer);rm.players.delete(p.id);if(!rm.players.size){rooms.delete(rm.code);return}
 if(rm.host===p.id)rm.host=([...rm.players.values()].find(x=>x.ws)||rm.players.values().next().value).id;roster(rm)}
wss.on('connection',(ws,req)=>{const ip=String(req.headers['x-forwarded-for']||req.socket.remoteAddress).split(',').pop().trim();let rm=null,me=null,n=0,t0=Date.now();ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
 const enter=(r,p)=>{rm=r;me=p;p.ws=ws;send(ws,{t:'joined',id:p.id,tok:p.tok,code:r.code});roster(r)};
 const add=(r,name)=>{const p={id:crypto.randomBytes(4).toString('hex'),tok:crypto.randomBytes(16).toString('hex'),name:clean(name)};r.players.set(p.id,p);if(!r.host)r.host=p.id;enter(r,p)};
 ws.on('message',d=>{if(Date.now()-t0>1000){t0=Date.now();n=0}if(++n>40)return;let m;try{m=JSON.parse(d)}catch{return}if(!m)return;
  if(m.t==='list')return send(ws,{t:'list',rooms:[...rooms.values()].filter(r=>r.open&&r.players.size<MAX).slice(0,30).map(r=>({code:r.code,n:r.players.size,host:r.players.get(r.host)?.name,mode:r.mode}))});
  if(!rm){if(m.t==='create'){if(rooms.size>=200)return send(ws,{t:'err',msg:'Сервер заполнен'});const r={code:code(),open:!!m.open,mode:m.mode===1?1:2,players:new Map(),host:null};rooms.set(r.code,r);return add(r,m.name)}
   if(m.t==='join'){const f=fails.get(ip)||0;if(f>=10)return send(ws,{t:'err',msg:'Слишком много попыток, подождите минуту'});const r=rooms.get(String(m.code).toUpperCase());
    if(!r){fails.set(ip,f+1);return send(ws,{t:'err',msg:'Комната не найдена'})}
    const old=[...r.players.values()].find(p=>p.tok===m.tok);if(old){clearTimeout(old.timer);old.ws?.terminate();return enter(r,old)}
    if(r.players.size>=MAX)return send(ws,{t:'err',msg:'Комната заполнена'});return add(r,m.name)}return}
  if(m.t==='p')all(rm,{t:'p',id:me.id,d:m.d},ws);
  else if(m.t==='w'&&rm.host===me.id)all(rm,{t:'w',d:m.d},ws);
  else if(m.t==='leave'){drop(rm,me);rm=me=null}});
 ws.on('close',()=>{if(!rm||me.ws!==ws)return;const r=rm,p=me;p.ws=null;
  if(r.host===p.id){const nx=[...r.players.values()].find(x=>x.ws);if(nx)r.host=nx.id}
  p.timer=setTimeout(()=>drop(r,p),HOLD);roster(r)})});
setInterval(()=>{for(const w of wss.clients){if(!w.alive){w.terminate();continue}w.alive=false;w.ping()}},10000);
setInterval(()=>fails.clear(),60000);
srv.listen(process.env.PORT||8080,()=>console.log('ready'));

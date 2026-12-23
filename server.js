const http=require('http'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const MAX=50,GRACE=+process.env.GRACE||30000,AFK=600000,TICK=100;
const rooms=new Map();let bytes=0;
const all=()=>[...rooms.values()].flatMap(r=>[...r.players.values()]);
const count=()=>all().length; // место за отключившимся держится GRACE мс
const raw=(ws,s)=>{if(ws&&ws.readyState===1&&ws.bufferedAmount<262144){bytes+=Buffer.byteLength(s);ws.send(s)}};
const send=(ws,o)=>raw(ws,JSON.stringify(o));
const cast=(r,o,skip)=>{const s=JSON.stringify(o);for(const p of r.players.values())if(p!==skip)raw(p.ws,s)};
const roomMsg=r=>cast(r,{t:'room',host:r.host,mode:r.mode,online:count(),max:MAX,players:[...r.players.values()].map(p=>({id:p.id,name:p.name,on:!!p.ws}))});
const everyRoom=()=>rooms.forEach(roomMsg);
const rnd=n=>crypto.randomBytes(n).toString('hex');
function code(){let c;do c=Array.from({length:6},()=>'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[crypto.randomInt(32)]).join('');while(rooms.has(c));return c}
function drop(r,p){r.players.delete(p.id);if(!r.players.size)rooms.delete(r.code);else if(r.host===p.id)migrate(r);everyRoom()}
function migrate(r){const n=[...r.players.values()].find(p=>p.ws);if(n)r.host=n.id}
function enter(ws,m){
  let r=m.t==='join'?rooms.get(String(m.code).toUpperCase()):null;
  if(m.t==='join'&&!r)return send(ws,{t:'err',msg:'Комната не найдена'});
  let p=r&&m.tok?[...r.players.values()].find(x=>x.tok===m.tok):null;
  if(p){const old=p.ws;p.ws=null;if(old){old.p=null;old.terminate()}}
  else{if(count()>=MAX)return send(ws,{t:'err',msg:`Сервер заполнен (${MAX}/${MAX})`});
    if(!r){r={code:code(),mode:m.mode,players:new Map(),chat:[],w:null};rooms.set(r.code,r)}
    p={id:rnd(4),tok:rnd(16),name:String(m.name||'Игрок').trim().slice(0,16)||'Игрок'};r.players.set(p.id,p);r.host=r.host||p.id}
  Object.assign(p,{ws,v:m.v|0,d:null,ver:0,seen:{},off:0,act:Date.now()});ws.r=r;ws.p=p;
  send(ws,{t:'joined',id:p.id,tok:p.tok,code:r.code});everyRoom();
  if(r.w)send(ws,r.w);send(ws,{t:'chat_hist',msgs:r.chat})}
const vec=a=>Array.isArray(a)&&a.length===3&&a.every(Number.isFinite);
function handle(ws,m){
  if(m.t==='create'||m.t==='join'){if(!ws.p)enter(ws,m);return}
  const {r,p}=ws;if(!p)return;p.act=Date.now();
  if(m.t==='p'){if(m.d&&vec(m.d.p)){p.d=m.d;p.ver++}}
  else if(m.t==='w'){if(r.host===p.id&&m.d){r.w={t:'w',d:m.d};r.dirty=true}}
  else if(m.t==='chat'&&typeof m.id==='string'&&m.id.length<=64&&typeof m.text==='string'){
    let c=r.chat.find(x=>x.id===m.id);
    if(c)return send(ws,{t:'chat',...c});
    if(Date.now()-(p.chat||0)<250)return;p.chat=Date.now();
    c={id:m.id,from:p.id,name:p.name,text:m.text.slice(0,200),ts:Date.now()};r.chat.push(c);if(r.chat.length>100)r.chat.shift();cast(r,{t:'chat',...c})}
  else if(m.t==='leave'){ws.p=null;drop(r,p)}}
const srv=http.createServer((q,res)=>{res.setHeader('content-type','application/json');res.end(JSON.stringify({online:count(),max:MAX,rooms:rooms.size,rssMB:Math.round(process.memoryUsage().rss/1e6),cpu:process.cpuUsage(),sentMB:Math.round(bytes/1e6)}))});
const wss=new WebSocketServer({server:srv,maxPayload:4096,perMessageDeflate:false});
wss.on('connection',ws=>{
  if(wss.clients.size>MAX+20)return ws.close(1013);
  let n=0,from=Date.now();ws.alive=true;
  const idle=setTimeout(()=>{if(!ws.p)ws.terminate()},15000);
  ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  ws.on('message',b=>{const now=Date.now();if(now-from>1000){from=now;n=0}if(++n>60)return;
    try{const m=JSON.parse(b);if(m)handle(ws,m)}catch(e){}});
  ws.on('close',()=>{clearTimeout(idle);const{r,p}=ws;if(p&&p.ws===ws){p.ws=null;p.off=Date.now();roomMsg(r)}})});
let k=0;
setInterval(()=>{k++;for(const r of rooms.values()){
  const list=[...r.players.values()];
  if(r.dirty){r.dirty=false;const s=JSON.stringify(r.w);for(const p of list)if(p.id!==r.host)raw(p.ws,s)}
  for(const me of list){if(!me.ws)continue;const out=[];
    for(const o of list){if(o===me||!o.ws||!o.d||me.seen[o.id]===o.ver)continue;
      const a=me.d,b=o.d,near=a&&a.car===b.car&&Math.hypot(a.p[0]-b.p[0],a.p[2]-b.p[2])<30;
      if(!near&&k%3)continue;me.seen[o.id]=o.ver;out.push([o.id,b])}
    if(!out.length)continue;
    if(me.v>=2)send(me.ws,{t:'ps',l:out});else for(const[id,d]of out)send(me.ws,{t:'p',id,d})}}},TICK);
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){ws.terminate();continue}ws.alive=false;ws.ping()}},15000);
setInterval(()=>{const now=Date.now();for(const r of rooms.values())for(const p of r.players.values()){
  if(!p.ws){if(now-p.off>GRACE)drop(r,p);else if(r.host===p.id&&now-p.off>5000){migrate(r);if(r.host!==p.id)roomMsg(r)}}
  else if(now-p.act>AFK){send(p.ws,{t:'err',msg:'Отключено за неактивность'});const ws=p.ws;ws.p=null;drop(r,p);ws.close()}}},1000);
srv.listen(process.env.PORT||3000);

'use strict';
// MAGICSTRAL — онлайн-сервер (комнаты, позы игроков, мир поездов, ЧАТ).
// Один WebSocket-сервер на Render: wss://magicstral-server.onrender.com
//
// Протокол клиента (MagicStral_online_*.html):
//   клиент -> сервер: create | join | leave | p (поза) | w (мир, только хост) | chat
//   сервер -> клиент: joined | room | p | w | err | chat | chat_hist
//
// ЧАТ (добавлено): блок «ЧАТ» ниже самодостаточный — если у вас свой server.js
// с дополнительными возможностями, перенесите в него только функцию handleChat,
// отправку истории sendHistory и вызовы в местах, помеченных  // [CHAT].

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 8;
const GRACE_MS = 2 * 60 * 1000;      // сколько держим место отключившегося игрока (переподключение по tok)
const CHAT_HIST = 50;                // сколько последних сообщений комната помнит для переподключения
const CHAT_MAX_LEN = 200;
const CHAT_RATE = { n: 5, per: 5000 }; // не больше 5 сообщений за 5 секунд от одного игрока

const rooms = new Map();             // code -> room
let seq = 0;

const rnd = n => Array.from({ length: n }, () => 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[Math.random() * 32 | 0]).join('');
const tx = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const cleanName = n => String(n == null ? '' : n).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 16) || 'Игрок';

function genCode() { for (;;) { const c = rnd(6); if (!rooms.has(c)) return c; } }

function roomInfo(room) {
  return {
    t: 'room', host: room.host, mode: room.mode,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name, on: p.on }))
  };
}
function broadcast(room, o, exceptId) {
  const s = JSON.stringify(o);
  for (const p of room.players.values())
    if (p.on && p.ws && p.id !== exceptId && p.ws.readyState === 1) p.ws.send(s);
}
const broadcastRoom = room => broadcast(room, roomInfo(room));

function removePlayer(room, p) {
  clearTimeout(p.timer);
  room.players.delete(p.id);
  if (p.ws && p.ws.ctx && p.ws.ctx.player === p) p.ws.ctx = null; // [CHAT] вышедший игрок больше не получает сообщения комнаты
  if (!room.players.size) { rooms.delete(room.code); return; }
  if (room.host === p.id) {
    const next = [...room.players.values()].find(x => x.on) || [...room.players.values()][0];
    room.host = next.id;
  }
  broadcastRoom(room);
}

// ================= ЧАТ =================
function sendHistory(room, p) {
  tx(p.ws, { t: 'chat_hist', msgs: room.chat });
}
function handleChat(room, p, m) {
  const id = typeof m.id === 'string' && /^[\w.\-]{1,64}$/.test(m.id) ? m.id : null;
  const text = typeof m.text === 'string'
    ? m.text.replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, CHAT_MAX_LEN) : '';
  if (!id || !text) return;
  // антиспам
  const t = Date.now();
  p.rate = (p.rate || []).filter(x => t - x < CHAT_RATE.per);
  if (p.rate.length >= CHAT_RATE.n) { tx(p.ws, { t: 'err', for: 'chat', msg: 'Слишком часто. Подождите пару секунд' }); return; }
  // защита от дублей (повторная отправка после обрыва связи): повторно подтверждаем только отправителю
  if (room.seen.has(id)) {
    const old = room.chat.find(x => x.id === id);
    if (old) tx(p.ws, Object.assign({ t: 'chat' }, old));
    return;
  }
  p.rate.push(t);
  const msg = { id, from: p.id, name: p.name, text, ts: t };
  room.seen.add(id);
  if (room.seen.size > 400) room.seen.delete(room.seen.values().next().value);
  room.chat.push(msg);
  if (room.chat.length > CHAT_HIST) room.chat.shift();
  broadcast(room, Object.assign({ t: 'chat' }, msg)); // всем в комнате, включая отправителя (подтверждение доставки)
}
// ================= /ЧАТ =================

function onJoinOk(ws, room, p) {
  ws.ctx = { room, player: p };
  tx(ws, { t: 'joined', id: p.id, tok: p.tok, code: room.code });
  broadcastRoom(room);
  sendHistory(room, p); // [CHAT] при (пере)подключении игрок снова получает историю
}

function handle(ws, m) {
  const ctx = ws.ctx;
  switch (m.t) {
    case 'create': {
      if (ctx) return;
      const room = { code: genCode(), host: null, mode: m.mode | 0, open: !!m.open, players: new Map(), chat: [], seen: new Set() };
      const p = { id: 'p' + (++seq), name: cleanName(m.name), tok: rnd(16), ws, on: true, timer: null, rate: [] };
      room.host = p.id; room.players.set(p.id, p); rooms.set(room.code, room);
      onJoinOk(ws, room, p);
      break;
    }
    case 'join': {
      if (ctx) return;
      const room = rooms.get(String(m.code || '').toUpperCase().trim());
      if (!room) return tx(ws, { t: 'err', msg: 'Комната не найдена. Проверьте код' });
      let p = m.tok ? [...room.players.values()].find(x => x.tok === m.tok) : null;
      if (p) { // переподключение
        clearTimeout(p.timer);
        if (p.ws && p.ws !== ws) { p.ws.ctx = null; try { p.ws.close(); } catch (e) {} }
        p.ws = ws; p.on = true;
      } else {
        if (room.players.size >= MAX_PLAYERS) return tx(ws, { t: 'err', msg: 'Комната заполнена (максимум ' + MAX_PLAYERS + ')' });
        p = { id: 'p' + (++seq), name: cleanName(m.name), tok: rnd(16), ws, on: true, timer: null, rate: [] };
        room.players.set(p.id, p);
      }
      onJoinOk(ws, room, p);
      break;
    }
    case 'leave':
      if (ctx) removePlayer(ctx.room, ctx.player);
      ws.ctx = null;
      break;
    case 'p':
      if (ctx && m.d) broadcast(ctx.room, { t: 'p', id: ctx.player.id, d: m.d }, ctx.player.id);
      break;
    case 'w':
      if (ctx && ctx.room.host === ctx.player.id && m.d) broadcast(ctx.room, { t: 'w', d: m.d }, ctx.player.id);
      break;
    case 'chat': // [CHAT]
      if (ctx) handleChat(ctx.room, ctx.player, m);
      break;
    default: break; // неизвестные типы молча игнорируем (не рвём связь)
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('MAGICSTRAL server OK. Rooms: ' + rooms.size);
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

wss.on('connection', ws => {
  ws.ctx = null; ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    try { handle(ws, m); } catch (e) { console.error('handle error', e); }
  });
  ws.on('close', () => {
    const c = ws.ctx; if (!c) return;
    const { room, player: p } = c;
    if (p.ws !== ws) return;            // уже переподключился с другого сокета
    p.on = false; p.ws = null;
    broadcastRoom(room);
    p.timer = setTimeout(() => { if (!p.on && room.players.get(p.id) === p) removePlayer(room, p); }, GRACE_MS);
  });
  ws.on('error', () => {});
});

// держим соединения живыми (Render рвёт молчащие сокеты) и чистим мёртвые
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => console.log('MAGICSTRAL server listening on', PORT));

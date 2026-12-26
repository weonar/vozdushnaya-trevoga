// Сервер «Воздушной тревоги»: соединяет игры по коду комнаты. Правила считает игра хозяина, здесь только пересылка.
//   /host?room=КОД&key=СЕКРЕТ   хозяин. Строки в обе стороны: "номер гостя<TAB>сообщение", вход гостя "номер<TAB>+", выход "номер<TAB>X"
//   /ws?room=КОД                гость, обычный протокол игры
import { DurableObject } from 'cloudflare:workers';
const GUESTS = 11, WAIT = 25000, MAX_GUEST = 20000, MAX_HOST = 900000;
const gone = t => JSON.stringify({ k: 'gone', t });
const NO_ROOM = 'Комната не найдена. Проверь код и попроси друга не закрывать игру.', LEFT = 'Хозяин комнаты вышел из игры.';

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname === '/') return new Response('Сервер «Воздушной тревоги» работает.', { headers: { 'content-type': 'text/plain; charset=utf-8' } });
    if (u.pathname !== '/host' && u.pathname !== '/ws') return new Response('Not found', { status: 404 });
    if ((req.headers.get('Upgrade') || '').toLowerCase() !== 'websocket') return new Response('WebSocket only', { status: 426 });
    const code = (u.searchParams.get('room') || '').toUpperCase();
    if (!/^[A-Z0-9]{4}$/.test(code)) return new Response('Bad room', { status: 400 });
    return env.ROOM.get(env.ROOM.idFromName(code)).fetch(req);
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) { super(ctx, env); ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong')); }
  host() { return this.ctx.getWebSockets('host').find(w => w.readyState === 1); }
  guest(id) { return this.ctx.getWebSockets('g' + id).find(w => w.readyState === 1); }

  async fetch(req) {
    const u = new URL(req.url), [client, ws] = Object.values(new WebSocketPair());
    // отказ отправляем внутри соединения, чтобы игра показала причину
    const deny = t => { ws.accept(); ws.send(gone(t)); ws.close(4000, 'no'); return new Response(null, { status: 101, webSocket: client }); };
    if (u.pathname === '/host') {
      const key = (u.searchParams.get('key') || '').slice(0, 64), h = this.host();
      if (key.length < 16) return new Response('Bad key', { status: 400 });
      const mine = (await this.ctx.storage.get('key')) === key;
      if (h && !mine) return deny('busy');
      for (const w of this.ctx.getWebSockets('host')) { w.serializeAttachment({ old: 1 }); w.close(4001, 'replaced'); }
      if (!mine) { this.kick(LEFT); await this.ctx.storage.put('key', key); }
      await this.ctx.storage.deleteAlarm();
      this.ctx.acceptWebSocket(ws, ['host']); ws.serializeAttachment({ host: 1 }); ws.send('0\tok');
    } else {
      const h = this.host();
      if (!h) return deny(NO_ROOM);
      if (this.ctx.getWebSockets('guest').filter(w => w.readyState === 1).length >= GUESTS) return deny('В комнате нет места.');
      const id = 1000 + crypto.getRandomValues(new Uint32Array(1))[0] % 2000000000;
      this.ctx.acceptWebSocket(ws, ['guest', 'g' + id]); ws.serializeAttachment({ id }); h.send(id + '\t+');
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, m) {
    if (typeof m !== 'string') return;
    const a = ws.deserializeAttachment() || {};
    if (a.host) {
      if (m === '0\tbye') { this.kick(LEFT); return this.ctx.storage.deleteAll(); }
      const i = m.indexOf('\t'); if (i < 1 || m.length > MAX_HOST) return;
      const g = this.guest(m.slice(0, i)), t = m.slice(i + 1); if (!g) return;
      if (t === 'X') g.close(1000, 'bye'); else g.send(t);
    } else if (a.id && m.length < MAX_GUEST && !m.includes('\n')) this.host()?.send(a.id + '\t' + m);
  }

  async webSocketClose(ws) {
    try { ws.close(1000, 'bye'); } catch {} // без ответа вторая сторона не узнает о закрытии
    const a = ws.deserializeAttachment() || {};
    if (a.id) this.host()?.send(a.id + '\tX');
    else if (a.host && !this.host()) await this.ctx.storage.setAlarm(Date.now() + WAIT); // вдруг у хозяина моргнул интернет
  }
  webSocketError(ws) { return this.webSocketClose(ws); }
  async alarm() { if (!this.host()) { this.kick(LEFT); await this.ctx.storage.deleteAll(); } }
  kick(t) { for (const w of this.ctx.getWebSockets('guest')) try { w.send(gone(t)); w.close(1000, 'gone'); } catch {} }
}

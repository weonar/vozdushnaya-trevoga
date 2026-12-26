// Сервер «Воздушной тревоги»: соединяет игры по коду комнаты. Правила считает игра хозяина, здесь только пересылка.
//   /host?room=КОД&key=СЕКРЕТ   хозяин. Строки в обе стороны: "номер гостя<TAB>сообщение", вход гостя "номер<TAB>+", выход "номер<TAB>X"
//   /ws?room=КОД                гость, обычный протокол игры
// Если хозяин пропал, гости получают {k:"nohost",w:мс}. Через w первый из них открывает /host?...&take=1 со своим ключом и становится хозяином.
// Кто хозяин, решает только этот объект, поэтому двух хозяев не бывает. Прежний хозяин с заменённым ключом получает {k:"taken"} и заходит гостем.
import { DurableObject } from 'cloudflare:workers';
const GUESTS = 11, WAIT = 45000, DEAD = 12000, HOLD = 8000, MAX_GUEST = 20000, MAX_HOST = 900000;
const gone = t => JSON.stringify({ k: 'gone', t });
// закрываем чуть позже: игра теряет последнее сообщение, если соединение закрыто сразу за ним
const shut = (w, c, r) => setTimeout(() => { try { w.close(c, r); } catch {} }, 700);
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
  host() { return this.ctx.getWebSockets('host').find(w => w.readyState === 1 && !(w.deserializeAttachment() || {}).old); }
  guest(id) { return this.ctx.getWebSockets('g' + id).find(w => w.readyState === 1); }
  guests() { return this.ctx.getWebSockets('guest').filter(w => w.readyState === 1 && !(w.deserializeAttachment() || {}).old); }
  tell(m) { const t = JSON.stringify(m); for (const w of this.guests()) try { w.send(t); } catch {} }

  // Хозяин на связи. Игра шлёт ping каждые 5 секунд; если их давно нет, соединение мёртвое, хотя и не закрыто
  async live() {
    const h = this.host(); if (!h) return null;
    const seen = Math.max(+(this.ctx.getWebSocketAutoResponseTimestamp(h) || 0), (h.deserializeAttachment() || {}).at || 0);
    if (Date.now() - seen < DEAD) return h;
    h.serializeAttachment({ old: 1 }); try { h.close(4002, 'silent'); } catch {}
    await this.lost(0); return null;
  }
  async lost(w) { // w: сколько миллисекунд ещё ждём прежнего хозяина
    await this.ctx.storage.put('till', Date.now() + w); await this.ctx.storage.setAlarm(Date.now() + WAIT); this.tell({ k: 'nohost', w });
  }

  async fetch(req) {
    const u = new URL(req.url), [client, ws] = Object.values(new WebSocketPair());
    // отказ отправляем внутри соединения, чтобы игра показала причину
    const deny = (t, c = 4000, r = 'no') => { ws.accept(); ws.send(c === 4003 ? '{"k":"taken"}' : gone(t)); shut(ws, c, r); return new Response(null, { status: 101, webSocket: client }); };
    const st = this.ctx.storage, h = await this.live();
    if (u.pathname === '/host') {
      const key = (u.searchParams.get('key') || '').slice(0, 64), take = u.searchParams.get('take');
      if (key.length < 16) return new Response('Bad key', { status: 400 });
      const cur = await st.get('key'), old = (await st.get('was')) || [], till = await st.get('till'), mine = cur === key;
      if (!mine && old.includes(key) && h) return deny('', 4003, 'taken');
      if (h && !mine) return deny('busy', 4004);
      if (take && !mine && (!cur || !till || Date.now() < till - 300)) return deny('busy', 4004);
      const heir = !mine && (take || old.includes(key));
      for (const w of this.ctx.getWebSockets('host')) { w.serializeAttachment({ old: 1 }); w.close(4001, 'replaced'); }
      if (!mine) {
        if (heir) await st.put('was', [...old.filter(k => k !== key), cur].slice(-12)); else { this.kick(LEFT); await st.delete('was'); }
        await st.put('key', key);
      }
      await st.deleteAlarm(); await st.delete('till');
      this.ctx.acceptWebSocket(ws, ['host']); ws.serializeAttachment({ host: 1, at: Date.now() }); ws.send('0\tok');
      if (mine || heir) { for (const w of this.guests()) ws.send((w.deserializeAttachment() || {}).id + '\t+'); this.tell({ k: 'host' }); }
    } else {
      const till = h ? 0 : await st.get('till');
      if (!h && !till) return deny(NO_ROOM);
      if (this.guests().length >= GUESTS) return deny('В комнате нет места.', 4005);
      const id = 1000 + crypto.getRandomValues(new Uint32Array(1))[0] % 2000000000;
      this.ctx.acceptWebSocket(ws, ['guest', 'g' + id]); ws.serializeAttachment({ id });
      if (h) h.send(id + '\t+'); else ws.send(JSON.stringify({ k: 'nohost', w: Math.max(0, till - Date.now()) }));
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, m) {
    if (typeof m !== 'string') return;
    const a = ws.deserializeAttachment() || {};
    if (a.old) return;
    if (a.host) {
      if (m === '0\tbye') { this.kick(LEFT); return this.ctx.storage.deleteAll(); }
      if (m === '0\tpass') { ws.serializeAttachment({ old: 1 }); return this.lost(0); } // хозяин вышел сам, ждать его не нужно
      const i = m.indexOf('\t'); if (i < 1 || m.length > MAX_HOST) return;
      const g = this.guest(m.slice(0, i)), t = m.slice(i + 1); if (!g) return;
      if (t === 'X') g.close(1000, 'bye'); else g.send(t);
    } else if (a.id && m.length < MAX_GUEST && !m.includes('\n')) {
      const h = await this.live();
      if (h) h.send(a.id + '\t' + m); else if (m === '{"k":"p"}') ws.send(m); // гость должен знать, что сервер жив
    }
  }

  async webSocketClose(ws) {
    try { ws.close(1000, 'bye'); } catch {} // без ответа вторая сторона не узнает о закрытии
    const a = ws.deserializeAttachment() || {};
    if (a.id) this.host()?.send(a.id + '\tX');
    else if (a.host && !a.old && !this.host() && await this.ctx.storage.get('key')) await this.lost(HOLD); // вдруг у хозяина моргнул интернет
  }
  webSocketError(ws) { return this.webSocketClose(ws); }
  async alarm() { if (!this.host()) { this.kick(LEFT); await this.ctx.storage.deleteAll(); } }
  kick(t) { for (const w of this.guests()) try { w.send(gone(t)); w.serializeAttachment({ old: 1 }); shut(w, 1000, 'gone'); } catch {} }
}

/* Cosmic Runner - server Quick Match versi Cloudflare Workers + Durable Object
 * Aturan sama dengan server.js (Node): antrean -> room 2-4 pemain -> server hanya meneruskan pesan.
 */
const MAXP = 4, MINP = 2, WAIT_MS = 6000, MAX_MSG_PER_SEC = 120;

export class Lobby {
  constructor(state, env) { this.queue = []; this.timer = null; this.rooms = 0; }

  async fetch(request) {
    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('Cosmic Runner server OK\nantrean: ' + this.queue.length + '\nroom aktif: ' + this.rooms + '\n',
        { headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
    }
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    this.handle(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  send(ws, o) { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) {} } }
  roomCode() { const c = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s = ''; for (let i = 0; i < 5; i++) s += c[Math.floor(Math.random() * c.length)]; return s; }
  broadcastQueue() { this.queue.forEach(w => this.send(w, { op: 'queue', n: this.queue.length })); }
  leaveQueue(ws) {
    const i = this.queue.indexOf(ws);
    if (i >= 0) { this.queue.splice(i, 1); ws.inQueue = false; this.broadcastQueue(); this.schedule(); }
  }
  schedule() {
    if (this.queue.length >= MAXP) { clearTimeout(this.timer); this.timer = null; this.makeMatch(); return; }
    if (this.queue.length >= MINP) { if (!this.timer) this.timer = setTimeout(() => { this.timer = null; this.makeMatch(); }, WAIT_MS); }
    else { clearTimeout(this.timer); this.timer = null; }
  }
  makeMatch() {
    const group = this.queue.splice(0, MAXP).filter(w => w.readyState === 1);
    if (group.length < MINP) { this.queue.unshift(...group); this.broadcastQueue(); this.schedule(); return; }
    const room = { host: group[0], guests: {} }, code = this.roomCode();
    this.rooms++;
    group.forEach((w, i) => { w.inQueue = false; w.room = room; w.gid = i; });
    this.send(group[0], { op: 'matched', role: 'host', code, n: group.length });
    group.slice(1).forEach((w, i) => {
      room.guests[i + 1] = w;
      this.send(group[0], { op: 'guestIn', id: i + 1 });
      this.send(w, { op: 'matched', role: 'guest', code, n: group.length });
    });
    this.broadcastQueue(); this.schedule();
  }
  leaveRoom(ws) {
    const room = ws.room; if (!room) return;
    ws.room = null;
    if (ws.gid === 0) {
      Object.keys(room.guests).forEach(id => { const g = room.guests[id]; if (g) { g.room = null; this.send(g, { op: 'hostOut' }); } });
      room.guests = {}; this.rooms = Math.max(0, this.rooms - 1);
    } else {
      delete room.guests[ws.gid];
      this.send(room.host, { op: 'guestOut', id: ws.gid });
    }
  }

  handle(ws) {
    ws.room = null; ws.gid = -1; ws.inQueue = false; ws.cnt = 0;
    const rl = setInterval(() => { ws.cnt = 0; }, 1000);
    ws.addEventListener('message', ev => {
      if (typeof ev.data !== 'string' || ev.data.length > 4096) return;
      if (++ws.cnt > MAX_MSG_PER_SEC) { if (ws.cnt > MAX_MSG_PER_SEC * 5) { try { ws.close(1008, 'rate'); } catch (e) {} } return; }
      let m; try { m = JSON.parse(ev.data); } catch (e) { return; }
      if (!m || typeof m.op !== 'string') return;
      switch (m.op) {
        case 'quick':
          if (ws.room || ws.inQueue) return;
          this.queue.push(ws); ws.inQueue = true; this.broadcastQueue(); this.schedule(); break;
        case 'cancel': this.leaveQueue(ws); break;
        case 'toGuest':
          if (ws.room && ws.gid === 0) this.send(ws.room.guests[m.id | 0], { op: 'fromHost', d: m.d });
          break;
        case 'toHost':
          if (ws.room && ws.gid > 0) this.send(ws.room.host, { op: 'fromGuest', id: ws.gid, d: m.d });
          break;
        case 'kick':
          if (ws.room && ws.gid === 0) {
            const g = ws.room.guests[m.id | 0];
            if (g) { delete ws.room.guests[m.id | 0]; g.room = null; this.send(g, { op: 'hostOut' }); }
          }
          break;
      }
    });
    const bye = () => { clearInterval(rl); this.leaveQueue(ws); this.leaveRoom(ws); };
    ws.addEventListener('close', bye);
    ws.addEventListener('error', bye);
  }
}

export default {
  async fetch(request, env) {
    const id = env.LOBBY.idFromName('main');
    return env.LOBBY.get(id).fetch(request);
  }
};

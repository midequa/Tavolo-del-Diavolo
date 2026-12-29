// Rete del Tavolo del Diavolo: come si parlano i telefoni.
//
// Prima i telefoni si collegavano direttamente tra loro (PeerJS/WebRTC). Con i dati del telefono il
// collegamento diretto spesso non passa, e il server "ponte" gratuito di PeerJS è stato chiuso: l'amico
// vedeva "tavolo non trovato". Ora ogni messaggio passa da due server pubblici e gratuiti (MQTT su
// WebSocket sicuro, la stessa porta delle pagine web), quindi funziona su qualsiasi rete, senza account.
// Si usano due server insieme: se uno non risponde, basta l'altro. I messaggi doppi vengono scartati.
//
// Questo file offre una classe Peer con gli stessi metodi usati prima da PeerJS (on, connect, reconnect,
// destroy, open, disconnected, destroyed), così il codice dei giochi resta lo stesso.
(function () {
  'use strict';
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const ROOT = 'tavolo-del-diavolo/v1/';
  const KEEPALIVE = 20;        // secondi: il server sa che siamo vivi
  const PING_MS = 4000;        // segno di vita su ogni collegamento tra telefoni
  const DEAD_MS = 15000;       // senza notizie per 15 s il collegamento è chiuso
  const KNOCK_MS = 7000;       // chi entra: dopo 7 s senza risposta il tavolo "non c'è"
  const rid = n => Array.from({ length: n }, () => 'abcdefghijklmnopqrstuvwxyz0123456789'[Math.floor(Math.random() * 36)]).join('');
  const enc = new TextEncoder(), dec = new TextDecoder();

  class Emitter {
    constructor() { this._h = {}; }
    on(ev, f) { (this._h[ev] = this._h[ev] || []).push(f); return this; }
    off(ev, f) { this._h[ev] = (this._h[ev] || []).filter(x => x !== f); return this; }
    emit(ev, ...a) { (this._h[ev] || []).slice().forEach(f => { try { f(...a); } catch (e) { console.error(e); } }); }
  }

  // ---- un client MQTT 3.1.1 minimo (solo quello che serve: connessione, iscrizione, pubblicazione) ----
  const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  function packet(type, body) {
    const len = []; let n = body.length;
    do { let d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 128; len.push(d); } while (n > 0);
    const out = new Uint8Array(1 + len.length + body.length);
    out[0] = type; out.set(len, 1); out.set(body, 1 + len.length); return out;
  }
  class Broker extends Emitter {
    constructor(url, topic) {
      super(); this.url = url; this.topic = topic; this.ready = false; this.stopped = false; this.wait = 1000;
      this.connect();
    }
    connect() {
      if (this.stopped) return;
      clearTimeout(this.again); clearInterval(this.ka);
      let ws;
      try { ws = new WebSocket(this.url, 'mqtt'); } catch (e) { return this.retry(); }
      this.ws = ws; ws.binaryType = 'arraybuffer'; this.buf = new Uint8Array(0); this.last = Date.now();
      ws.onopen = () => ws.send(packet(0x10, [...str('MQTT'), 4, 0x02, 0, KEEPALIVE, ...str('tdd-' + rid(12))]));
      ws.onmessage = ev => { if (ws === this.ws) this.feed(new Uint8Array(ev.data)); };
      ws.onclose = () => { if (ws !== this.ws) return; this.down(); this.retry(); };
      ws.onerror = () => { try { ws.close(); } catch (e) {} };
      this.ka = setInterval(() => {
        if (ws !== this.ws || ws.readyState !== 1) return;
        if (Date.now() - this.last > KEEPALIVE * 1500) { try { ws.close(); } catch (e) {} return; } // server muto: riapro
        ws.send(packet(0xC0, []));
      }, KEEPALIVE * 500);
    }
    retry() { if (this.stopped) return; clearTimeout(this.again); this.again = setTimeout(() => this.connect(), this.wait); this.wait = Math.min(this.wait * 2, 8000); }
    down() { clearInterval(this.ka); if (this.ready) { this.ready = false; this.emit('down'); } }
    kick() { if (!this.ready && !this.stopped && (!this.ws || this.ws.readyState > 1)) { this.wait = 1000; this.connect(); } }
    feed(data) {
      this.last = Date.now();
      const b = new Uint8Array(this.buf.length + data.length); b.set(this.buf); b.set(data, this.buf.length);
      let i = 0;
      while (i + 2 <= b.length) {
        let len = 0, mul = 1, j = i + 1, ok = false;
        while (j < b.length) { const d = b[j++]; len += (d & 127) * mul; mul *= 128; if (!(d & 128)) { ok = true; break; } }
        if (!ok || j + len > b.length) break;
        this.handle(b[i], b.subarray(j, j + len)); i = j + len;
      }
      this.buf = b.slice(i);
    }
    handle(h, body) {
      const t = h >> 4;
      if (t === 2) { // CONNACK
        if (body[1] !== 0) { try { this.ws.close(); } catch (e) {} return; }
        this.ws.send(packet(0x82, [0, 1, ...str(this.topic), 0]));
      } else if (t === 9) { // SUBACK
        this.wait = 1000; this.ready = true; this.emit('up');
      } else if (t === 3) { // PUBLISH
        const tl = (body[0] << 8) | body[1]; let p = 2 + tl; if ((h >> 1) & 3) p += 2;
        try { this.emit('msg', JSON.parse(dec.decode(body.subarray(p)))); } catch (e) {}
      }
    }
    send(topic, obj) {
      if (!this.ready || this.ws.readyState !== 1) return false;
      try { this.ws.send(packet(0x30, [...str(topic), ...enc.encode(JSON.stringify(obj))])); return true; } catch (e) { return false; }
    }
    stop() { this.stopped = true; clearTimeout(this.again); this.down(); try { this.ws.send(packet(0xE0, [])); this.ws.close(); } catch (e) {} }
  }

  // ---- collegamento con un altro telefono ----
  class Conn extends Emitter {
    constructor(owner, remote, cid) {
      super(); this.owner = owner; this.peer = remote; this.cid = cid; this.open = false; this.closed = false;
      this.lastIn = Date.now(); this.lastOut = 0;
    }
    _raw(k, d) { this.lastOut = Date.now(); this.owner._send(this.peer, { k, c: this.cid, d }); }
    _up() { if (this.open || this.closed) return; this.open = true; this.lastIn = Date.now(); this.emit('open'); }
    send(d) { if (this.open) this._raw('d', d); }
    close(quiet) {
      if (this.closed) return; this.closed = true;
      if (!quiet) this._raw('bye');
      this.open = false; delete this.owner._conns[this.cid]; this.emit('close');
    }
  }

  class Peer extends Emitter {
    constructor(id, opts) {
      super();
      if (id && typeof id === 'object') { opts = id; id = null; }
      this.id = id || 'p' + rid(12);
      this.open = false; this.disconnected = false; this.destroyed = false; this._conns = {}; this._seen = new Map(); this._n = 0;
      this._b = BROKERS.map(u => new Broker(u, ROOT + this.id));
      this._b.forEach(b => {
        b.on('up', () => this._state());
        b.on('down', () => this._state());
        b.on('msg', m => this._recv(m));
      });
      this._tick = setInterval(() => this._beat(), 1000);
      this._fail = setTimeout(() => { if (!this.open && !this.destroyed) this.emit('error', { type: 'network', message: 'Nessun server raggiungibile' }); }, 15000);
    }
    _state() {
      if (this.destroyed) return;
      const up = this._b.some(b => b.ready);
      if (up && !this.open) { clearTimeout(this._fail); this.open = true; this.disconnected = false; this.emit('open', this.id); }
      else if (!up && this.open) { this.open = false; this.disconnected = true; this.emit('disconnected', this.id); }
    }
    _send(to, m) {
      m.f = this.id; m.i = ++this._n; m.s = this._sid || (this._sid = rid(6));
      this._b.forEach(b => b.send(ROOT + to, m));
    }
    _recv(m) {
      if (this.destroyed || !m || !m.f || !m.c) return;
      // ogni messaggio arriva da entrambi i server: tengo solo il primo
      const key = m.f + '/' + m.s, seen = this._seen.get(key) || new Set();
      if (seen.has(m.i)) return;
      seen.add(m.i); if (seen.size > 400) seen.delete(seen.values().next().value); this._seen.set(key, seen);
      let c = this._conns[m.c];
      if (m.k === 'hi') {
        if (!c) {
          c = this._conns[m.c] = new Conn(this, m.f, m.c);
          this.emit('connection', c);
        }
        c._raw('ok'); setTimeout(() => c._up(), 0);
        return;
      }
      if (!c || c.peer !== m.f) { if (m.k !== 'bye') this._send(m.f, { k: 'bye', c: m.c }); return; }
      c.lastIn = Date.now();
      if (m.k === 'ok') { clearInterval(c._knock); clearTimeout(c._knockT); c._up(); }
      else if (m.k === 'd') { if (!c.open) c._up(); c.emit('data', m.d); }
      else if (m.k === 'bye') c.close(true);
    }
    _beat() {
      const now = Date.now();
      Object.values(this._conns).forEach(c => {
        if (!c.open) return;
        if (now - c.lastIn > DEAD_MS) return c.close(true);
        if (now - c.lastOut > PING_MS) c._raw('pi');
      });
    }
    connect(remote) {
      const c = new Conn(this, remote, rid(10));
      this._conns[c.cid] = c;
      const knock = () => { if (!c.open && !c.closed) c._raw('hi'); };
      knock(); c._knock = setInterval(knock, 1500);
      c._knockT = setTimeout(() => {
        clearInterval(c._knock);
        if (c.open || c.closed) return;
        this.emit('error', { type: 'peer-unavailable', message: 'Could not connect to peer ' + remote });
        c.close(true);
      }, KNOCK_MS);
      return c;
    }
    reconnect() {
      if (this.destroyed) throw new Error('Peer distrutto');
      this._b.forEach(b => b.kick());
    }
    disconnect() { /* i server si ricollegano da soli */ }
    destroy() {
      if (this.destroyed) return;
      Object.values(this._conns).forEach(c => c.close());
      this.destroyed = true; this.open = false; this.disconnected = true;
      clearInterval(this._tick); clearTimeout(this._fail);
      setTimeout(() => this._b.forEach(b => b.stop()), 200); // il tempo di mandare i saluti
      this.emit('close');
    }
  }
  // quando il telefono riapre la pagina, ricollego subito i server senza aspettare
  document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible') live.forEach(p => { try { if (!p.destroyed) p.reconnect(); } catch (e) {} }); });
  // la pagina si chiude (o si cambia pagina): saluto subito gli altri, così chi ha creato il tavolo
  // sa che sono uscito senza aspettare 15 secondi
  window.addEventListener('pagehide', () => live.forEach(p => Object.values(p._conns).forEach(c => { try { c.close(); } catch (e) {} })));
  const live = new Set();
  window.Peer = class extends Peer { constructor(a, b) { super(a, b); live.add(this); this.on('close', () => live.delete(this)); } };
})();

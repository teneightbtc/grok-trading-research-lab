'use strict';
// Resilient single websocket: connect timeout, idle watchdog, hard abandon (no waiting for a close handshake),
// exponential backoff with jitter, generation counter so stale sockets can never deliver messages or stay open.
const C = require('./common');
module.exports = function wsconn({ name, url, onOpen, onMessage, idleMs = 90000, connectMs = 15000, maxBackoff = 300000, ping, autoStart = true, onConnect }) {
  const s = C.src(name);
  let stopped = !autoStart, ws = null, gen = 0, backoff = 2000, lastMsg = Date.now(), openedAt = 0, timer = null, reconnectT = null;
  const st = { send(obj) { if (ws && ws.readyState === 1) { ws.send(JSON.stringify(obj)); return true; } return false; }, isOpen: () => !!ws && ws.readyState === 1,
    lastMsg: () => lastMsg, openedAt: () => openedAt, running: () => !stopped,
    stop(reason = 'stopped') { stopped = true; clearTimeout(reconnectT); const old = ws; ws = null; gen++; if (old) { old.onopen = old.onmessage = old.onerror = old.onclose = null; try { old.close(); } catch {} } s.status = reason; },
    start() { if (!stopped) return; stopped = false; backoff = 2000; connect(); },
    kill(reason) { if (ws) abandon(reason); } };
  function abandon(reason) {
    const old = ws; ws = null; gen++;
    if (old) { old.onopen = old.onmessage = old.onerror = old.onclose = null; try { old.close(); } catch {} } // fire-and-forget
    s.status = `down (${reason}) retry in ${Math.round(backoff / 1000)}s`; s.reconnects = (s.reconnects || 0) + 1;
    C.log(`[${name}] ${reason}; reconnect in ${backoff}ms`);
    clearTimeout(reconnectT); if (stopped) return; reconnectT = setTimeout(connect, backoff + Math.random() * 1000);
    backoff = Math.min(backoff * 2, typeof maxBackoff === 'function' ? maxBackoff() : maxBackoff); // 10-31: maxBackoff may be a function (pumpchain public standby)
  }
  function connect() {
    if (ws || stopped) return; // single connection invariant
    try { onConnect && onConnect(); } catch {}
    const my = ++gen; s.status = 'connecting'; openedAt = 0;
    let sock; try { sock = new WebSocket(url); } catch (e) { C.srcErr(name, e); return abandon('construct failed'); }
    ws = sock;
    const ct = setTimeout(() => { if (my === gen && sock.readyState !== 1) abandon('connect timeout'); }, connectMs);
    sock.onopen = () => { clearTimeout(ct); if (my !== gen) { try { sock.close(); } catch {} return; }
      openedAt = lastMsg = Date.now(); s.status = 'up'; s.connectedAt = C.times().utc;
      try { onOpen(st); } catch (e) { C.srcErr(name, e); } };
    sock.onmessage = (ev) => { if (my !== gen) return; lastMsg = Date.now(); s.lastActivity = C.times().utc; if (Date.now() - openedAt > 60000) backoff = 2000; try { onMessage(ev.data, st); } catch (e) { C.srcErr(name, e); } };
    sock.onerror = (e) => { if (my !== gen) return; C.srcErr(name, e.message || 'ws error'); };
    sock.onclose = (e) => { clearTimeout(ct); if (my !== gen) return; abandon(`closed ${e.code}`); };
  }
  timer = setInterval(() => {
    if (ws && ws.readyState === 1) { if (Date.now() - lastMsg > idleMs) abandon(`idle ${Math.round((Date.now() - lastMsg) / 1000)}s`); else if (ping) try { ping(st); } catch {} }
    else if (ws && ws.readyState >= 2) abandon('socket closing/closed without event');
  }, 10000);
  C.bus.on('clock-jump', (ms) => { if (ws) { lastMsg = Date.now(); abandon(`clock jump ${Math.round(ms / 1000)}s (suspend?)`); backoff = 2000; } });
  if (!stopped) connect();
  return st;
};

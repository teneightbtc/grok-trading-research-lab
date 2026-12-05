'use strict';
// Per-host fetch guard (installed once by patching globalThis.fetch; every module's fetch goes through it):
//  - per-host pacing (min gap between request starts) shared by ALL callers of that host (several modules hit DexScreener / RH RPC
//    with their own throttles -> combined rate got the server IP Cloudflare-1015-banned)
//  - circuit breaker: 429/403/503, or an HTML page where an API was called (Cloudflare block/challenge) -> host OPEN with
//    exponential backoff + jitter (honours Retry-After); while open, calls fail fast with err.circuit=true (no network)
//  - log once per open/close; C.srcErr suppresses circuit errors (counted in src.circuitSkips) so logs aren't spammed
const C = require('./common');
if (!globalThis.__hostguard) {
  const raw = globalThis.fetch.bind(globalThis);
  const ms = (k, d) => (process.env[k] != null ? Number(process.env[k]) : d);
  const CFG = { // min ms between request starts per host; maxWait: queue wait before failing fast
    'api.dexscreener.com': { gap: ms('HG_DS_GAP_MS', 350) }, // ~170/min (DS documents 300/min)
    'swap-api.pump.fun': { gap: ms('HG_PUMP_GAP_MS', 1500) },
    'rpc.mainnet.chain.robinhood.com': { gap: ms('HG_RH_GAP_MS', 1000), startMul: 2, decayEvery: 15, maxWait: 20e3 }, // public RH RPC Cloudflare WAF: 403-html blocks at ~100 req/min; batched callers stay <30/min
    // 10-15: GT public API (30/min documented; this IP gets 429s well below that) -> 20/min ceiling, priority lanes and 5xx backoff.
    // High priority (default: reconcile peak verification) may queue up to 45 s; low priority (init.hgPriority='low': snapshotter holder
    // info, validator samples) only takes an idle slot, at most lowPerMin/min, and never while the host is backing off (mul > 1.5).
    'api.geckoterminal.com': { gap: ms('HG_GT_GAP_MS', 3000), maxWait: 45e3, lowPerMin: 6, trip5xx: true },
    'api.coingecko.com': { gap: 2500 },
    'api.mainnet-beta.solana.com': { gap: 260 },
    'solana-rpc.publicnode.com': { gap: ms('HG_PUBLICNODE_GAP_MS', 600), maxWait: 3e3 }, // lib/solrpc history offload; full queue -> fail fast -> mainnet-beta fallback
    'pump.mypinata.cloud': { gap: 150, content: 1 }, 'gateway.pinata.cloud': { gap: 500, content: 1 }, 'ipfs.io': { gap: 1000, content: 1 }, // token metadata (socials); ipfs.io 429s this server. content: per-object 403/HTML (unpinned CID, gateway page) is not a host block // HTTP only (websockets don't use fetch); shares the per-IP limit with our ws
  };
  const H = new Map(); // host -> {next, fails, openUntil, opens, why}
  // warm-up: hosts with cfg.startMul begin with a wider gap that decays (x0.9 per 50 clean replies) - post-restart bursts (discovery +
  // slow sweep) tripped the RH Cloudflare WAF for 2-6 min after every restart
  const st = (h) => { let x = H.get(h); if (!x) H.set(h, (x = { next: 0, fails: 0, openUntil: 0, opens: 0, skips: 0, why: null, mul: CFG[h]?.startMul || 1, okRun: 0 })); return x; };
  const cerr = (h, x) => { const e = new Error(`circuit open ${h} (${x.why}) ${Math.ceil((x.openUntil - Date.now()) / 1000)}s`); e.circuit = true; x.skips++; return e; };
  function trip(h, x, why, retryAfter) {
    x.fails++; x.why = why;
    const base = Math.min(600e3, 15e3 * 2 ** Math.min(x.fails - 1, 6)), wait = Math.max(base * (0.75 + Math.random() * 0.5), (retryAfter || 0) * 1000);
    x.openUntil = Date.now() + wait; x.opens++;
    C.log(`[hostguard] ${h} OPEN ${Math.round(wait / 1000)}s (${why}, consecutive ${x.fails})`);
  }
  globalThis.fetch = async function guardedFetch(input, init) {
    let h; try { h = new URL(typeof input === 'string' ? input : input.url).host; } catch { return raw(input, init); }
    const cfg = CFG[h]; if (!cfg) return raw(input, init); // only guarded hosts
    const x = st(h), now = Date.now();
    if (x.openUntil > now) throw cerr(h, x);
    if (init?.hgPriority === 'low' && cfg.lowPerMin != null) { // low priority: idle slot only, capped per minute, none under backoff
      const lw = (x.low ||= { t: 0, n: 0 }); if (now - lw.t > 60e3) { lw.t = now; lw.n = 0; }
      if (x.next > now || lw.n >= cfg.lowPerMin || (x.mul || 1) > 1.5) { x.lowSkips = (x.lowSkips || 0) + 1; const e = new Error(`hostguard ${h} low-priority skipped`); e.circuit = true; e.lowPrio = true; throw e; }
      lw.n++; }
    if (init && 'hgPriority' in init) { init = { ...init }; delete init.hgPriority; }
    { const at = Math.max(now, x.next); if (at - now > (cfg.maxWait || 8e3)) { const e = new Error(`hostguard ${h} queue full (${Math.round((at - now) / 1000)}s)`); e.circuit = true; x.skips++; throw e; }
      x.next = at + cfg.gap * (x.mul || 1); if (at > now) await new Promise((r) => setTimeout(r, at - now)); if (x.openUntil > Date.now()) throw cerr(h, x);
      // caller's AbortSignal.timeout expired while queued for pacing: that is back-pressure, not a host error (was logged as 'aborted due to timeout')
      if (init?.signal?.aborted) { const e = new Error(`hostguard ${h} paced past caller timeout`); e.circuit = true; x.skips++; throw e; } }
    const t0 = Date.now(); let r;
    try { r = await raw(input, init); } catch (e) {
      // caller's AbortSignal.timeout started before pacing; if we queued, the remaining budget was too short -> back-pressure
      // (counted as circuit skip), not a host failure. Otherwise name the host (was an anonymous 'operation was aborted due to timeout').
      if (e && (e.name === 'TimeoutError' || e.name === 'AbortError')) { const q = t0 - now; const er = new Error(`${h} timeout after ${Date.now() - t0}ms (queued ${q}ms)`); er.name = e.name; if (q > 1000) { er.circuit = true; x.skips++; } throw er; }
      throw e; }
    const ct = r.headers.get('content-type') || '', bad = r.status === 429 || r.status === 503 || (cfg.trip5xx && (r.status === 502 || r.status === 504)) || (!cfg.content && (r.status === 403 || /text\/html/i.test(ct)));
    // adaptive pacing: a 429 means our sustained rate is above the host's limit -> widen this host's gap x1.5 (max x8); 50 clean
    // responses in a row narrow it again by 10% (floor = configured gap). Stops the open/recover flapping every ~90 s that lost data.
    // Cloudflare WAF answers over-rate with 403 + HTML (RH public RPC) -> same treatment as 429
    if (r.status === 429) { x.mul = Math.min(8, (x.mul || 1) * 1.5); x.okRun = 0; }
    else if (r.status === 403 && /text\/html/i.test(ct)) { x.mul = Math.min(3, (x.mul || 1) * 1.5); x.okRun = 0; } // WAF block isn't purely rate-driven: cap (x8 starved the RH poller)
    else if (!bad && x.mul > 1 && ++x.okRun >= (CFG[h].decayEvery || 50)) { x.mul = Math.max(1, x.mul * 0.9); x.okRun = 0; }
    if (bad) { trip(h, x, `HTTP ${r.status}${/html/.test(ct) ? ' html' : ''}`, Number(r.headers.get('retry-after')) || 0); try { await r.body?.cancel(); } catch {} throw cerr(h, x); }
    if (x.fails) { C.log(`[hostguard] ${h} recovered after ${x.fails} trips`); x.fails = 0; x.why = null; }
    return r;
  };
  const orig = C.srcErr;
  C.srcErr = (name, e) => { if (e && e.circuit) { const s = C.src(name); s.circuitSkips = (s.circuitSkips || 0) + 1; s.lastCircuit = `${C.times().utc} ${e.message}`; return; } return orig(name, e); };
  setInterval(() => { const s = C.src('hostguard'); s.status = 'up'; s.lastActivity = C.times().utc;
    s.hosts = Object.fromEntries([...H].map(([h, x]) => [h, { open: x.openUntil > Date.now() ? Math.ceil((x.openUntil - Date.now()) / 1000) + 's' : 'closed', opens: x.opens, skips: x.skips, why: x.why, gapMs: Math.round(CFG[h].gap * (x.mul || 1)), ...(x.lowSkips ? { lowSkips: x.lowSkips } : {}) }])); }, 15e3).unref();
  globalThis.__hostguard = H;
}
module.exports = globalThis.__hostguard;

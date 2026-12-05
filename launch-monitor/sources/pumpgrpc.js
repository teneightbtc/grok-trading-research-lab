'use strict';
// SHADOW pump.fun + PumpSwap feed over Chainstack Yellowstone gRPC (2026-10-12). Evaluation only: decodes the same events as
// sources/pumpchain.js (lib/pumpdecode) but NEVER emits pp:trade / recordEvent / recordLaunch -> no effect on scanner, alerts, candles.
// Head-to-head vs pumpchain: per-signature both/only-one + receive-time delta, per-minute event counts, creates/grads by mint,
// post-graduation canonical-pool AMM coverage, disconnects. Per-minute rows -> table grpc_shadow_minute; live stats on health.sources.pumpgrpc.
// Env: CHAINSTACK_GRPC_URL, CHAINSTACK_GRPC_TOKEN (never logged). PUMPGRPC_COMMITMENT (default processed).
const C = require('../lib/common'), D = require('../lib/pumpdecode'), P = require('../lib/prices');
const NAME = 'pumpgrpc';
const URL_ = process.env.CHAINSTACK_GRPC_URL, TOKEN = process.env.CHAINSTACK_GRPC_TOKEN;
const red = (x) => { let t = String(x ?? ''); for (const v of [URL_, TOKEN]) if (v) t = t.split(v).join('<redacted>'); return t.slice(0, 300); };
const PRIMARY = process.env.PUMPGRPC_PRIMARY === '1'; // 2026-10-13 cutover: feed txs into sources/pumpchain.js (C.pumpchainIngest)
const IDLE_MS = 30e3, PING_MS = 10e3, MATCH_WAIT_MS = 90e3, GRAD_CHECK_MS = 4 * 60e3;
const q = (a, p) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };

// 2026-11-02 dbcgap: PUMPGRPC_DBC=1 also subscribes Meteora DBC txs (filter 'dbc'); InitializeVirtualPool txs are handed to
// sources/newpads.js via bus 'dbc:init' (the public-ws DBC socket is down most nights). DBC txs never reach pumpchainIngest.
const DBC = 'dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN', DBC_ON = process.env.PUMPGRPC_DBC === '1';
const isDbcInit = (logs) => Array.isArray(logs) && logs.some((l) => /Instruction: InitializeVirtualPool/.test(l));
/** routing for one update (unit-tested): dbc = DBC-only match (skip the pump path), init = hand to newpads */
function route(filters, logs) { const f = filters || []; const dbc = f.includes('dbc'), pump = f.includes('pump') || f.includes('amm') || !f.length;
  return { pumpPath: pump, dbcInit: dbc && isDbcInit(logs) }; }
function buildRequest(commitment, pingId, dbc = DBC_ON) {
  const f = (prog) => ({ vote: false, failed: false, accountInclude: [prog], accountExclude: [], accountRequired: [] });
  const r = { accounts: {}, slots: {}, transactionsStatus: {}, blocks: {}, blocksMeta: {}, entry: {}, accountsDataSlice: [], commitment,
    transactions: { pump: f(D.PUMP), amm: f(D.AMM) } };
  if (dbc) r.transactions.dbc = f(DBC);
  if (pingId != null) r.ping = { id: pingId };
  return r;
}

/** pure comparison core (unit-tested): feed it gRPC and pumpchain sightings, call flush(now) each minute. */
function createComparator() {
  const sig = new Map(); // sig -> {g, c, slot}
  const mints = { create: new Map(), grad: new Map() }; // mint -> {g, c}
  const grads = new Map(); // mint -> {at, pool, gAmm, quote}
  const poolToGrad = new Map();
  const cur = () => ({ gTx: 0, cTx: 0, both: 0, onlyG: 0, onlyC: 0, dMs: [], gTrades: 0, gAmm: 0, gAmmCanon: 0, gCreates: 0, gGrads: 0, gLagMs: [], disconnects: 0, decodeErrors: 0 });
  let m = cur(); const tot = { both: 0, onlyG: 0, onlyC: 0, gradsChecked: 0, gradAmmG: 0, gradAmmC: 0, gradAmmOnlyG: 0, gradAmmOnlyC: 0, createOnlyG: 0, createOnlyC: 0, createBoth: 0, gradOnlyG: 0, gradOnlyC: 0, gradBoth: 0 };
  return {
    m: () => m, tot,
    grpcTx(s, now, slot, events, errors) { m.gTx++; m.decodeErrors += errors || 0; const e0 = sig.get(s); if (e0) e0.g = e0.g || now; else sig.set(s, { g: now, slot });
      for (const e of events) {
        if (e.timestamp) m.gLagMs.push(now - e.timestamp * 1000);
        if (e.kind === 'trade') m.gTrades++;
        else if (e.kind === 'amm') { m.gAmm++; const g = poolToGrad.get(e.pool); if (g && !g.gAmm) g.gAmm = now; }
        else if (e.kind === 'create') { m.gCreates++; const x = mints.create.get(e.mint) || {}; x.g = x.g || now; mints.create.set(e.mint, x); }
        else if (e.kind === 'complete') { m.gGrads++; const x = mints.grad.get(e.mint) || {}; x.g = x.g || now; mints.grad.set(e.mint, x); this.grad(e.mint, e.quote_mint, now); }
      } },
    canonAmm() { m.gAmmCanon++; },
    chainTx(s, now) { m.cTx++; const e0 = sig.get(s); if (e0) e0.c = e0.c || now; else sig.set(s, { c: now }); },
    chainMint(kind, mint, now) { const x = mints[kind].get(mint) || {}; x.c = x.c || now; mints[kind].set(mint, x); if (kind === 'grad') this.grad(mint, null, now); },
    grad(mint, quote, now) { if (grads.has(mint)) return; let pool = null; try { pool = P.pumpCanonicalPool(mint, quote || D.WSOL); } catch {} const g = { at: now, pool, gAmm: 0 }; grads.set(mint, g); if (pool) poolToGrad.set(pool, g); },
    disconnect() { m.disconnects++; },
    flush(now, chainAmmPriced) {
      for (const [k, e] of sig) { if (now - (e.g || e.c) < MATCH_WAIT_MS) continue; sig.delete(k);
        if (e.g && e.c) { m.both++; tot.both++; m.dMs.push(e.c - e.g); } else if (e.g) { m.onlyG++; tot.onlyG++; } else { m.onlyC++; tot.onlyC++; } }
      for (const kind of ['create', 'grad']) for (const [k, x] of mints[kind]) { if (now - Math.min(x.g || Infinity, x.c || Infinity) < 3 * 60e3) continue; mints[kind].delete(k);
        const p = kind === 'create' ? 'create' : 'grad'; if (x.g && x.c) tot[p + 'Both']++; else if (x.g) tot[p + 'OnlyG']++; else tot[p + 'OnlyC']++; }
      for (const [mint, g] of grads) { if (now - g.at < GRAD_CHECK_MS) continue; grads.delete(mint); if (g.pool) poolToGrad.delete(g.pool);
        const cAt = chainAmmPriced?.get(mint); const hitG = !!g.gAmm, hitC = !!(cAt && cAt - g.at <= GRAD_CHECK_MS);
        tot.gradsChecked++; if (hitG) tot.gradAmmG++; if (hitC) tot.gradAmmC++; if (hitG && !hitC) tot.gradAmmOnlyG++; if (hitC && !hitG) tot.gradAmmOnlyC++; }
      const out = { ...m, dMs: undefined, gLagMs: undefined, dMsP50: q(m.dMs, 0.5), dMsP10: q(m.dMs, 0.1), dMsP90: q(m.dMs, 0.9), cFirstPct: m.dMs.length ? +(100 * m.dMs.filter((d) => d < 0).length / m.dMs.length).toFixed(1) : null,
        gLagP50: q(m.gLagMs, 0.5), gLagP90: q(m.gLagMs, 0.9), pendingSigs: sig.size };
      m = cur(); return out;
    },
  };
}

module.exports = function start() {
  const s = C.src(NAME); s.status = 'starting'; s.mode = PRIMARY ? 'PRIMARY (feeds pumpchain handleLogs; public ws = hot standby)' : 'SHADOW (not feeding scanner/alerts/candles)';
  if (!URL_ || !TOKEN) { s.status = 'disabled (no CHAINSTACK_GRPC_URL/TOKEN)'; return; }
  const { default: Client, CommitmentLevel } = require('@triton-one/yellowstone-grpc');
  const COMMIT = CommitmentLevel[(process.env.PUMPGRPC_COMMITMENT || 'processed').toUpperCase()] ?? CommitmentLevel.PROCESSED;
  C.db.exec('CREATE TABLE IF NOT EXISTS grpc_shadow_minute (ts_ms INTEGER PRIMARY KEY, j TEXT)');
  const ins = C.db.prepare('INSERT OR REPLACE INTO grpc_shadow_minute VALUES (?,?)'), poolQ = C.db.prepare('SELECT base_mint, quote_mint FROM pumpswap_pools WHERE pool=?');
  const cmp = createComparator(); s.totals = cmp.tot;
  Object.assign(s, { txs: 0, trades: 0, ammTrades: 0, creates: 0, completes: 0, connects: 0, disconnects: 0, msgs: 0, bytes: 0 });
  const canonCache = new Map();
  function isCanon(pool) { let v = canonCache.get(pool); if (v !== undefined) return v; const r = poolQ.get(pool); if (!r) return false;
    const mint = r.base_mint === D.WSOL ? r.quote_mint : r.base_mint, qm = r.base_mint === D.WSOL ? r.base_mint : r.quote_mint;
    v = P.pumpCanonicalPool(mint, qm) === pool; if (canonCache.size > 100000) canonCache.clear(); canonCache.set(pool, v); return v; }
  // pumpchain sightings (hook emitted after its own dedupe, successful txs only) + its create/grad events
  C.bus.on('pumpchain:tx', (k, t) => cmp.chainTx(k, t));
  C.bus.on('event', (e) => { if (e?.source !== 'pumpchain' || !e.token) return; if (e.kind === 'chain-create') cmp.chainMint('create', e.token, Date.now()); else if (e.kind === 'graduation') cmp.chainMint('grad', e.token, Date.now()); });
  const lastSeen = new Map(); setInterval(() => { const cut = Date.now() - 120e3; for (const [k, t] of lastSeen) if (t < cut) lastSeen.delete(k); }, 30e3).unref();

  let client = null, stream = null, lastData = 0, backoff = 1000, pingId = 1, connectedAt = 0, gen = 0, timer = null;
  // 10-15 lag resubscribe: the lag streaks (10-14 12:35Z, 20:21Z, 10-15 04:07Z) were a subscription that kept streaming but fell further behind
  // (delivery ~16k tx/min vs ~35k produced, data age +30-40 s/min, for up to 40 min) while our process was idle (load 0.5, loop p99 25 ms, public
  // ws in the same process on time) and drained 100k tx/min once data arrived -> upstream. A fresh subscription starts at the head
  // (10-14 20:30Z idle reconnect: 395 s -> 1.2 s in one minute). Public ws covers the gap (pumpchain lag failover is unchanged).
  const LAG_RESUB_MS = Number(process.env.GRPC_LAG_RESUB_MS || 45e3), LAG_RESUB_EVERY_MS = 5 * 60e3; let lagWin = [], lastResub = 0;
  const close = (why) => { const st = stream; stream = null; if (st) { try { st.removeAllListeners(); st.on('error', () => {}); st.cancel?.(); st.end?.(); } catch {} } if (client) { try { client.close?.(); } catch {} client = null; } if (why) { s.disconnects++; cmp.disconnect(); s.lastDisconnect = `${C.times().utc} ${red(why)}`; C.log(`[${NAME}] disconnected: ${red(why)}`); } };
  const schedule = () => { if (timer) return; const d = backoff; backoff = Math.min(backoff * 2, 30e3); s.status = `reconnecting in ${d / 1000}s`; timer = setTimeout(() => { timer = null; connect(); }, d); timer.unref?.(); };
  async function connect() {
    const my = ++gen; close();
    try {
      client = new Client(URL_, TOKEN, { 'grpc.max_receive_message_length': 64 * 1024 * 1024 });
      await client.connect(); const st = await client.subscribe(); if (my !== gen) { try { st.cancel?.(); } catch {} return; } stream = st;
      st.on('data', (d) => { if (my !== gen) return; lastData = Date.now(); s.msgs++; try { onData(d); } catch (e) { C.srcErr(NAME, red(e.message)); } });
      const fail = (why) => { if (my !== gen) return; gen++; close(why); schedule(); };
      st.on('error', (e) => fail(`error ${e.code ?? ''} ${e.details || e.message}`)); st.on('end', () => fail('stream end')); st.on('close', () => fail('stream close'));
      await new Promise((res, rej) => st.write(buildRequest(COMMIT), (e) => (e ? rej(e) : res())));
      connectedAt = lastData = Date.now(); s.connects++; s.status = PRIMARY ? 'up (primary)' : 'up (shadow)'; C.log(`[${NAME}] connected + subscribed (pump + PumpSwap${DBC_ON ? ' + DBC' : ''} tx, ${PRIMARY ? 'primary' : 'shadow'})`);
    } catch (e) { if (my !== gen) return; gen++; close(`connect failed ${e.code ?? ''} ${e.details || e.message}`); schedule(); }
  }
  function onData(d) {
    if (d.pong || d.ping) { s.lastPing = C.times().utc; return; }
    const tx = d.transaction; if (!tx?.transaction) return; const now = Date.now();
    const sg = D.b58(Buffer.from(tx.transaction.signature)); if (lastSeen.has(sg)) return; lastSeen.set(sg, now);
    const meta = tx.transaction.meta;
    if (DBC_ON) { const rt = route(d.filters, meta?.logMessages); if (rt.dbcInit && !meta?.err) { s.dbcInits = (s.dbcInits || 0) + 1; try { C.bus.emit('dbc:init', { sig: sg, info: tx.transaction, at: now }); } catch (e) { C.srcErr(NAME, red(e.message)); } }
      if (!rt.pumpPath) { s.dbcTxs = (s.dbcTxs || 0) + 1; return; } }
    const r = meta?.err ? null : D.decodeLogs(meta?.logMessages || []);
    // data age (2026-10-14): receive time - newest event block time; fed to pumpchain's lag failover with every ingest
    let lagMs = null; if (r) for (const e of r.events) if (e.timestamp) { const l = now - e.timestamp * 1000; if (lagMs == null || l < lagMs) lagMs = l; }
    if (lagMs != null) { s.lagMs = lagMs; lagWin.push([now, lagMs]); if (lagWin.length > 4000) lagWin.splice(0, 2000); }
    if (PRIMARY) { const ing = C.pumpchainIngest; if (ing) { try { ing({ signature: sg, err: meta?.err || null, logs: meta?.logMessages || [], lagMs }); s.ingested = (s.ingested || 0) + 1; } catch (e) { s.ingestErrors = (s.ingestErrors || 0) + 1; C.srcErr(NAME, red(e.message)); } } else s.ingestMissing = (s.ingestMissing || 0) + 1; }
    if (meta?.err) return;
    s.txs++; s.decodeErrors = (s.decodeErrors || 0) + r.errors;
    for (const e of r.events) { if (e.kind === 'trade') s.trades++; else if (e.kind === 'amm') { s.ammTrades++; if (isCanon(e.pool)) cmp.canonAmm(); } else if (e.kind === 'create') s.creates++; else if (e.kind === 'complete') s.completes++; }
    s.lastSlot = Number(tx.slot); s.lastTx = C.times(now).utc;
    cmp.grpcTx(sg, now, s.lastSlot, r.events, r.errors);
  }
  setInterval(() => { // keepalive + idle watchdog
    const now = Date.now();
    if (stream && now - lastData > IDLE_MS) { gen++; close(`idle ${Math.round((now - lastData) / 1000)}s`); schedule(); return; }
    if (stream) { lagWin = lagWin.filter((x) => now - x[0] < 20e3); const med = lagWin.length >= 50 ? q(lagWin.map((x) => x[1]), 0.5) : null;
      if (med != null && med > LAG_RESUB_MS && now - connectedAt > 60e3 && now - lastResub > LAG_RESUB_EVERY_MS) {
        lastResub = now; s.lagResubs = (s.lagResubs || 0) + 1; lagWin = []; backoff = 1000; gen++; close(`lagging: median data age ${Math.round(med / 1000)}s -> resubscribe at head`); schedule(); return; } }
    if (stream) { try { stream.write(buildRequest(COMMIT, pingId++), () => {}); } catch {} if (connectedAt && now - connectedAt > 60e3) backoff = 1000; }
  }, PING_MS).unref?.();
  setInterval(() => { try { // per-minute head-to-head row
    const pc = C.src('pumpchain'), now = Date.now(); let priced = null; try { priced = require('./pumpchain')._ammPriced; } catch {}
    const prev = s._pcPrev || {}; const pcNow = { trades: pc.trades || 0, ammTrades: pc.ammTrades || 0, creates: pc.creates || 0, completes: pc.completes || 0 };
    const row = cmp.flush(now, priced); Object.assign(row, { cTrades: pcNow.trades - (prev.trades ?? pcNow.trades), cAmmCanon: pcNow.ammTrades - (prev.ammTrades ?? pcNow.ammTrades), cCreates: pcNow.creates - (prev.creates ?? pcNow.creates), cGrads: pcNow.completes - (prev.completes ?? pcNow.completes), grpcUp: !!stream, chainStatus: pc.status });
    if ((stream && now - lastData < 60e3) || (pcNow.trades + pcNow.ammTrades) > ((prev.trades ?? 0) + (prev.ammTrades ?? 0))) s.progressAt = (s.progressAt || 0) + 1;
    s._pcPrev = pcNow; s.lastMinute = row; s.lastActivity = C.times(now).utc; ins.run(now, JSON.stringify(row));
  } catch (e) { C.srcErr(NAME, red(e.message)); } }, 60e3).unref?.();
  s.progressAt = 0; connect();
};
module.exports._createComparator = createComparator; module.exports._buildRequest = buildRequest; module.exports._route = route;

'use strict';
// New launch-pad coverage (log-only), all free endpoints:
//  - Meteora DBC (program dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN, verified executable 2026-10-11): public-ws logsSubscribe,
//    filter 'Instruction: InitializeVirtualPool*' (~2 per 90 s), then getTransaction (public HTTP, paced). Mint = DBC ix account #3
//    (base_mint; == inner initializeMint), creator = #2, config = #0; name/symbol/uri borsh-decoded from the ix data.
//    pad: 'star.fun' if the mint has Star's vanity suffix 'star' (Star reserves a vanity mint per launch; its curves run on DBC),
//    else 'meteora-dbc' (config key kept in extras for later partner mapping: Believe/Jupiter Studio/bags/...).
//    Bandwidth: ~57 KB/s on the public ws (all DBC swaps are streamed) -> NEWPADS_DBC=0 disables.
//  - star.fun presales (vault program DJBVrVcy98wCaL4W3Ri4YmBvSXyD5nRAbR7igAMcTRQA, verified as owner of a Star vault): public
//    indexer https://indexer.star.fun/api/vaults polled every 10 min -> table star_vaults (vaults carry no mint until launch).
//  - torchpad.fun (Robinhood) lives in sources/robinhood.js (same getLogs batch).
const C = require('../lib/common'); require('../lib/hostguard');
const { b58decode } = require('../lib/solpda'); const D = require('../lib/pumpdecode');
const NAME = 'newpads';
const DBC = 'dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN';
const PUBLIC_WS = 'wss://api.mainnet-beta.solana.com', PUBLIC_HTTP = 'https://api.mainnet-beta.solana.com';
const db = C.db;
db.exec(`CREATE TABLE IF NOT EXISTS star_vaults (vault TEXT PRIMARY KEY, id INTEGER, maker TEXT, pool TEXT, symbol TEXT, name TEXT, created_utc TEXT,
  start_time INTEGER, end_time INTEGER, min_raise REAL, max_raise REAL, total_raised REAL, depositors INTEGER, status INTEGER, first_seen TEXT, updated TEXT)`);
const upV = db.prepare(`INSERT INTO star_vaults VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(vault) DO UPDATE SET pool=excluded.pool, symbol=excluded.symbol,
  name=excluded.name, total_raised=excluded.total_raised, depositors=excluded.depositors, status=excluded.status, updated=excluded.updated`);
function decodeDbcInit(data58) { // -> {name, symbol, uri} or null
  try { return decodeDbcInitBuf(Buffer.from(b58decode(data58))); } catch { return null; }
}
function decodeDbcInitBuf(b) { // raw ix data (8-byte discriminator + borsh name/symbol/uri) -> {name, symbol, uri} or null
  try { b = Buffer.from(b); let o = 8; const str = () => { const n = b.readUInt32LE(o); o += 4; if (n > 400) throw new Error('len'); const s = b.slice(o, o + n).toString('utf8'); o += n; return s; };
    return { name: str(), symbol: str(), uri: str() }; } catch { return null; }
}
// DBC VirtualPool account (424 B, verified 2026-10-11 on 8 traded pools vs DexScreener priceNative, ratio 1.000+-0.03):
// config @72, creator @104, base_mint @136, base_vault @168, quote_vault @200, base_reserve u64 @232, quote_reserve u64 @240, sqrt_price u128 @280 (Q64.64)
// price (quote per base, UI) = (sqrt / 2^64)^2 * 10^(baseDec - quoteDec)
// after sqrt_price: activation_point u64 @296, pool_type u8 @304, is_migrated u8 @305, ..., migration_progress u8 @308
// (0 pre-bonding-curve, 1 post-bonding-curve = curve complete, 2 locked vesting, 3 created pool). Verified 2026-10-12 on 25 DBC pools
// that have a Meteora DAMM v2 pair on DexScreener: all is_migrated=1, progress=3.
function dbcPoolPrice(buf, baseDec = 6, quoteDec = 9) {
  if (!buf || buf.length < 296) return null; const sq = buf.readBigUInt64LE(280) + (buf.readBigUInt64LE(288) << 64n); if (sq === 0n) return null;
  const r = Number(sq) / 2 ** 64; const mig = buf.length >= 309 ? { isMigrated: buf[305], migrationProgress: buf[308] } : {};
  return { price: r * r * 10 ** (baseDec - quoteDec), baseReserve: buf.readBigUInt64LE(232), quoteReserve: buf.readBigUInt64LE(240), ...mig };
}
function parseDbcTx(tx, sig) { // jsonParsed getTransaction -> launch rec or null
  const ixs = tx?.transaction?.message?.instructions || []; const ix = ixs.find((i) => i.programId === DBC && (i.accounts || []).length >= 10);
  if (!ix) return null;
  const inner = (tx.meta?.innerInstructions || []).flatMap((x) => x.instructions).find((i) => /initializeMint/.test(i.parsed?.type || ''));
  const mint = inner?.parsed?.info?.mint || ix.accounts[3]; const md = decodeDbcInit(ix.data) || {};
  return { chain: 'solana', pad: /star$/.test(mint) ? 'star.fun' : 'meteora-dbc', source: NAME, token: mint, name: md.name || null, symbol: md.symbol || null,
    creator: ix.accounts[2], quote: ix.accounts[4] === 'So11111111111111111111111111111111111111112' ? 'SOL' : ix.accounts[4], tx: sig,
    ms: tx.blockTime ? tx.blockTime * 1000 : Date.now(), extras: { uri: md.uri || null, config: ix.accounts[0], pool: ix.accounts[5], program: DBC, mintMatchesAcct3: mint === ix.accounts[3] } };
}
// 2026-11-02 dbcgap: the public-ws DBC socket is down most of ~17:00-09:00 Dubai (per-IP rejects, 'Invalid status code' -> 1006,
// 120 s backoff) and newpads is the ONLY meteora-dbc launch source -> 25-35% of DBC launches (and their graduations) never recorded.
// sources/pumpgrpc.js (PUMPGRPC_DBC=1) now also subscribes DBC txs on Chainstack gRPC and emits 'dbc:init' with the raw
// SubscribeUpdateTransactionInfo. Parsed here without an HTTP getTransaction (no blockTime in the update -> receive time).
const isDbcInitLogs = (logs) => Array.isArray(logs) && logs.some((l) => /Instruction: InitializeVirtualPool/.test(l));
function parseDbcGrpc(info, sig, nowMs = Date.now()) { // yellowstone SubscribeUpdateTransactionInfo -> launch rec or null
  const msg = info?.transaction?.message, meta = info?.meta; if (!msg || !meta || meta.err) return null;
  const keys = [...(msg.accountKeys || []), ...(meta.loadedWritableAddresses || []), ...(meta.loadedReadonlyAddresses || [])].map((k) => D.b58(Buffer.from(k)));
  const ix = (msg.instructions || []).find((i) => keys[i.programIdIndex] === DBC && (i.accounts?.length || 0) >= 10); if (!ix) return null;
  const acc = [...ix.accounts].map((n) => keys[n]); if (acc.some((a) => !a)) return null;
  const md = decodeDbcInitBuf(ix.data) || {}; const mint = acc[3];
  return { chain: 'solana', pad: /star$/.test(mint) ? 'star.fun' : 'meteora-dbc', source: NAME, token: mint, name: md.name || null, symbol: md.symbol || null,
    creator: acc[2], quote: acc[4] === 'So11111111111111111111111111111111111111112' ? 'SOL' : acc[4], tx: sig,
    ms: nowMs, extras: { uri: md.uri || null, config: acc[0], pool: acc[5], program: DBC, mintMatchesAcct3: true, via: 'grpc' } };
}
function createSigDedupe(ttlMs = 30 * 60e3, max = 20000) { // ws + gRPC both see every init -> handle each signature once
  const m = new Map();
  return (sig, now = Date.now()) => { if (m.has(sig)) return false; m.set(sig, now);
    if (m.size > max) { const cut = now - ttlMs; for (const [k, t] of m) { if (t >= cut && m.size <= max / 2) break; m.delete(k); } } return true; };
}
module.exports = function start() {
  const s = C.src(NAME); s.status = 'up'; Object.assign(s, { dbcInits: 0, dbcLaunches: 0, dbcTxFail: 0, dbcBytes: 0, starVaults: 0 });
  const httpQ = new C.Throttle(1200, 300);
  const rpc = (method, params) => httpQ.push(async () => { C.countCall('solana-public'); const r = await fetch(PUBLIC_HTTP, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }), signal: AbortSignal.timeout(15000) });
    if (!r.ok) throw new Error(`public rpc ${method} HTTP ${r.status}`); const j = await r.json(); if (j.error) throw new Error(`public rpc ${method}: ${j.error.message}`); return j.result; });
  async function fetchInit(sig, tries = 0) {
    try { const tx = await rpc('getTransaction', [sig, { encoding: 'jsonParsed', maxSupportedTransactionVersion: 0, commitment: 'confirmed' }]);
      if (!tx) { if (tries < 3) setTimeout(() => fetchInit(sig, tries + 1), 5000 * (tries + 1)); else s.dbcTxFail++; return; }
      const rec = parseDbcTx(tx, sig); if (rec && C.recordLaunch(rec)) { s.dbcLaunches++; s.lastActivity = C.times().utc; }
    } catch (e) { if (tries < 3) setTimeout(() => fetchInit(sig, tries + 1), 8000 * (tries + 1)); else { s.dbcTxFail++; C.srcErr(NAME, e); } }
  }
  const firstSeen = createSigDedupe();
  if (process.env.NEWPADS_DBC !== '0') {
    require('../lib/wsconn')({ name: `${NAME}:dbc`, url: process.env.NEWPADS_DBC_WS || PUBLIC_WS, /* 10-31: overridable, same per-IP public host as pumpchain's 3 sockets + HTTP RPC */ idleMs: 120e3, maxBackoff: 120e3,
      onOpen: (st) => st.send({ jsonrpc: '2.0', id: 1, method: 'logsSubscribe', params: [{ mentions: [DBC] }, { commitment: 'confirmed' }] }),
      onMessage: (data) => { s.dbcBytes += data.length; if (!data.includes('InitializeVirtualPool')) return; const v = JSON.parse(data).params?.result?.value; if (!v || v.err) return;
        if (isDbcInitLogs(v.logs)) { s.dbcInitsWs = (s.dbcInitsWs || 0) + 1; if (!firstSeen(v.signature)) { s.dbcInitDup = (s.dbcInitDup || 0) + 1; return; } s.dbcInits++; fetchInit(v.signature); } } });
    // 2026-11-02 dbcgap: gRPC copy of the same init (sources/pumpgrpc.js, PUMPGRPC_DBC=1). Whichever feed sees it first wins.
    C.bus.on('dbc:init', (u) => { try {
      s.dbcInitsGrpc = (s.dbcInitsGrpc || 0) + 1; if (!u?.sig || !firstSeen(u.sig)) { s.dbcInitDup = (s.dbcInitDup || 0) + 1; return; } s.dbcInits++;
      const rec = parseDbcGrpc(u.info, u.sig, u.at); if (!rec) { s.dbcGrpcParseFail = (s.dbcGrpcParseFail || 0) + 1; fetchInit(u.sig); return; } // fallback: HTTP getTransaction
      if (C.recordLaunch(rec)) { s.dbcLaunches++; s.dbcLaunchesGrpc = (s.dbcLaunchesGrpc || 0) + 1; s.lastActivity = C.times().utc; }
    } catch (e) { C.srcErr(NAME, e); } });
  } else s.note = 'DBC disabled (NEWPADS_DBC=0)';
  async function starPoll() {
    try { C.countCall('star-indexer'); const r = await fetch('https://indexer.star.fun/api/vaults', { headers: { 'user-agent': 'Mozilla/5.0 (launch-monitor/1.0)' }, signal: AbortSignal.timeout(15000) });
      if (!r.ok) throw new Error(`star indexer HTTP ${r.status}`); const arr = await r.json(); const now = C.times().utc;
      for (const v of arr || []) upV.run(v.vault_address, v.id, v.maker_address, v.pool_address, v.symbol, v.name, v.created_at, v.start_time, v.end_time, v.minimum_raise_target, v.maximum_raise_target, v.total_raised, v.depositors_count, v.status, now, now);
      s.starVaults = (arr || []).length; s.lastActivity = now;
    } catch (e) { C.srcErr(NAME, e); }
  }
  starPoll(); setInterval(starPoll, 10 * 60e3);
  // ---- DBC candles (free): poll the virtual-pool accounts of DBC launches (public getMultipleAccounts, 100 per call) and emit
  // 'curve:price' -> candles builds 1-min bars. <2h old: every 15 s; 2-24h: every 5 min. Quote SOL only (other quotes: no USD -> skipped).
  const L2 = require('../lib/labels2'); const dbcInfo = new Map(); // token -> {dec, supplySet}
  const dbcRows = db.prepare("SELECT token, pad, ts_ms, quote, json_extract(extras,'$.pool') pool FROM launches WHERE chain='solana' AND pad IN ('meteora-dbc','star.fun') AND ts_ms > ?");
  let dbcBusy = false, lastSlow = 0; const dbcGrad = new Set(), dbcPre = new Set(); const gradSeen = db.prepare("SELECT 1 FROM graduations WHERE chain='solana' AND token=?");
  async function dbcPoll() {
    if (dbcBusy) return; dbcBusy = true;
    try { const now = Date.now(), slow = now - lastSlow > 5 * 60e3; if (slow) lastSlow = now;
      const rows = dbcRows.all(now - 24 * 3600e3).filter((r) => r.pool && r.quote === 'SOL' && (now - r.ts_ms < 2 * 3600e3 || slow));
      const need = rows.filter((r) => !dbcInfo.has(r.token)).slice(0, 100);
      if (need.length) { const mi = await rpc('getMultipleAccounts', [need.map((r) => r.token), { encoding: 'base64', dataSlice: { offset: 36, length: 9 } }]);
        (mi?.value || []).forEach((a, i) => { if (!a) return; const b = Buffer.from(a.data[0], 'base64'); const dec = b[8], sup = Number(b.readBigUInt64LE(0)) / 10 ** dec;
          dbcInfo.set(need[i].token, { dec }); if (sup > 0) L2.setSupply('solana', need[i].token, sup, 'getTokenSupply'); }); }
      const ready = rows.filter((r) => dbcInfo.has(r.token));
      for (let i = 0; i < ready.length; i += 100) { const ch = ready.slice(i, i + 100);
        const pa = await rpc('getMultipleAccounts', [ch.map((r) => r.pool), { encoding: 'base64', dataSlice: { offset: 0, length: 312 } }]); const t = Date.now();
        (pa?.value || []).forEach((a, j) => { if (!a || a.owner !== DBC) return; const p = dbcPoolPrice(Buffer.from(a.data[0], 'base64'), dbcInfo.get(ch[j].token).dec, 9);
          if (p && !(p.migrationProgress >= 1)) dbcPre.add(ch[j].token);
          if (p && p.migrationProgress >= 1 && !dbcGrad.has(ch[j].token)) { dbcGrad.add(ch[j].token); // curve complete -> graduation (migration to DAMM follows)
            // only a transition we observed (seen pre-graduation, or first seen < 3 min after launch) has a real graduation time; pools already
            // migrated when first polled (restart backlog, slow 5-min cadence gaps) are logged as 'migration-late' (no grad_ms fabricated)
            const timed = dbcPre.has(ch[j].token) || t - ch[j].ts_ms < 3 * 60e3;
            if (!timed && !gradSeen.get(ch[j].token)) { C.recordEvent({ chain: 'solana', kind: 'migration-late', pad: ch[j].pad, source: NAME, token: ch[j].token, ms: t, extras: { dbc_progress: p.migrationProgress, is_migrated: p.isMigrated, pool: ch[j].pool, note: 'already migrated when first polled; graduation time unknown' } }); s.dbcLateMigrations = (s.dbcLateMigrations || 0) + 1; }
            else if (!gradSeen.get(ch[j].token)) { C.recordEvent({ chain: 'solana', kind: 'graduation', pad: ch[j].pad, source: NAME, token: ch[j].token, ms: t, extras: { quote_mint: 'So11111111111111111111111111111111111111112', dbc_progress: p.migrationProgress, is_migrated: p.isMigrated, pool: ch[j].pool, basis: 'dbc-virtual-pool' } });
              s.dbcGraduations = (s.dbcGraduations || 0) + 1; C.log(`[${NAME}] DBC GRADUATED ${ch[j].pad} ${ch[j].token} (progress ${p.migrationProgress}, migrated ${p.isMigrated})`); } }
          if (p && p.price > 0 && !(p.migrationProgress >= 1 && dbcGrad.has(ch[j].token) && p.isMigrated)) { C.bus.emit('curve:price', { chain: 'solana', token: ch[j].token, pad: ch[j].pad, t0: ch[j].ts_ms, price_native: p.price, quote: 'SOL', src: 'dbc-pool', ts: t, slow: now - ch[j].ts_ms >= 2 * 3600e3 }); s.dbcPrices = (s.dbcPrices || 0) + 1; } }); }
      s.dbcWatched = rows.length; s.lastActivity = C.times().utc;
    } catch (e) { C.srcErr(NAME, e); } dbcBusy = false;
  }
  setInterval(dbcPoll, 15e3);
  setInterval(() => { s.lastActivity = s.lastActivity || C.times().utc; s.dbcMBperH = +(s.dbcBytes / 1e6 / Math.max(1 / 60, (Date.now() - startedAt) / 3600e3)).toFixed(1); }, 60e3);
  const startedAt = Date.now();
};
Object.assign(module.exports, { decodeDbcInit, decodeDbcInitBuf, parseDbcTx, parseDbcGrpc, isDbcInitLogs, createSigDedupe, dbcPoolPrice, DBC });

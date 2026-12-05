'use strict';
// Data collection for a future scorer. Log-only. Snapshots at 1/5/15 min, outcomes at 1h/6h/24h.
// Sampling + thresholds are documented in README.md ("Data collection").
const C = require('../lib/common');
const curves = require('../lib/curves');
const Prices = require('../lib/prices');
const NAME = 'snapshotter';
const env = (k, d) => (process.env[k] != null ? Number(process.env[k]) : d);
const SNAP_BATCH = env('SNAP_BATCH', 300); // jobs per 5s cycle
const GT_MAX_Q = env('GT_MAX_Q', 3); // GeckoTerminal is ~10/min: queue at most this many holder lookups, skip the rest (kept snapshot cycles stuck ~90s)
const PUMP_DEEP_SAMPLE = env('PUMP_DEEP_SAMPLE', 0.2);   // share of pump.fun launches that get GT holder snapshots at 5/15m
const MAX_TRADE_SUBS = env('MAX_TRADE_SUBS', 300);       // concurrent PumpPortal token-trade subscriptions
const GT_PER_MIN = env('GT_PER_MIN', 10);                // GeckoTerminal free tier is 30/min
const HOT_MCAP = env('SNAP_HOT_MCAP', 15000);            // coins worth holder lookups regardless of the random deep sample
const HELIUS = process.env.HELIUS_API_KEY ? `https://mainnet.helius-rpc.com/?api-key=${process.env.HELIUS_API_KEY}` : 'https://api.mainnet-beta.solana.com';
const RH_RPC = process.env.ALCHEMY_KEY ? `https://robinhood-mainnet.g.alchemy.com/v2/${process.env.ALCHEMY_KEY}` : 'https://rpc.mainnet.chain.robinhood.com';
const UA = 'Mozilla/5.0 (launch-monitor/1.0)';
const SNAP = { '1m': 60e3, '5m': 300e3, '15m': 900e3 };
const OUT = { '1h': 3600e3, '6h': 6 * 3600e3, '24h': 24 * 3600e3 };
const DS_CHAIN = { solana: 'solana', robinhood: 'robinhood' };
const GT_NET = { solana: 'solana', robinhood: 'robinhood' };
const CURVE_DEX = new Set(['pumpfun', 'launchlab', 'raydium-launchlab', 'bonk', 'pons']);
// labels (see README): applied to price vs launch price (native/quote units)
const TH = { pumped: 2.0, dumped: 0.5, rugLiqDrop: 0.1, rugDevSoldPct: 90, rugRet: 0.3 };

const db = C.db;
db.exec(`
CREATE TABLE IF NOT EXISTS snap_jobs (chain TEXT, token TEXT, kind TEXT, due_ms INTEGER, done INTEGER DEFAULT 0, deep INTEGER DEFAULT 0,
  PRIMARY KEY(chain, token, kind));
CREATE INDEX IF NOT EXISTS ix_jobs_due ON snap_jobs(done, due_ms);
CREATE TABLE IF NOT EXISTS snapshots (chain TEXT, token TEXT, pad TEXT, checkpoint TEXT, ts_utc TEXT, ts_dubai TEXT, ts_ms INTEGER,
  price_native REAL, price_usd REAL, mcap_usd REAL, liq_usd REAL, holders INTEGER, top10_pct REAL, dev_pct REAL,
  early_buys_3s INTEGER, early_buys_10s INTEGER, buys INTEGER, sells INTEGER, uniq_buyers INTEGER, dev_sold_pct REAL,
  socials TEXT, has_twitter INTEGER, has_telegram INTEGER, has_website INTEGER, dev_prior_launches INTEGER,
  dex TEXT, deep INTEGER, sources TEXT, extras TEXT, PRIMARY KEY(chain, token, checkpoint));
CREATE TABLE IF NOT EXISTS outcomes (chain TEXT, token TEXT, pad TEXT, horizon TEXT, ts_utc TEXT, ts_dubai TEXT, ts_ms INTEGER,
  price_native REAL, price_usd REAL, launch_price REAL, peak_price REAL, ret_vs_launch REAL, ret_vs_peak REAL,
  liq_usd REAL, liq_max REAL, liq_pulled INTEGER, graduated INTEGER, dex TEXT, label TEXT, extras TEXT,
  PRIMARY KEY(chain, token, horizon));
CREATE TABLE IF NOT EXISTS dev_wallets (chain TEXT, creator TEXT, launches INTEGER DEFAULT 0, first_seen TEXT, last_seen TEXT,
  pumped INTEGER DEFAULT 0, flat INTEGER DEFAULT 0, dumped INTEGER DEFAULT 0, rugged INTEGER DEFAULT 0, unknown INTEGER DEFAULT 0,
  PRIMARY KEY(chain, creator));
CREATE TABLE IF NOT EXISTS price_marks (chain TEXT, token TEXT, ts_ms INTEGER, price_native REAL, liq_usd REAL, src TEXT);
CREATE INDEX IF NOT EXISTS ix_pm ON price_marks(chain, token);
CREATE TABLE IF NOT EXISTS live_stats (mint TEXT PRIMARY KEY, t0 INTEGER, data TEXT, updated INTEGER);`);

const q = {
  job: db.prepare('INSERT OR IGNORE INTO snap_jobs (chain,token,kind,due_ms,deep) VALUES (?,?,?,?,?)'),
  due: db.prepare('SELECT j.*, l.pad, l.creator, l.quote, l.tx, l.ts_ms AS launch_ms, l.extras AS lextras FROM snap_jobs j JOIN launches l ON l.chain=j.chain AND l.token=j.token WHERE j.done=0 AND j.due_ms<=? ORDER BY j.due_ms LIMIT 200'),
  dropStale: db.prepare('UPDATE snap_jobs SET done=3 WHERE done=0 AND kind=? AND due_ms<?'),
  dueSnaps: db.prepare("SELECT j.*, l.pad, l.creator, l.quote, l.tx, l.ts_ms AS launch_ms, l.extras AS lextras FROM snap_jobs j JOIN launches l ON l.chain=j.chain AND l.token=j.token WHERE j.done=0 AND j.due_ms<=? AND j.kind IN ('1m','5m','15m') ORDER BY j.due_ms DESC LIMIT ?"),
  dueOuts: db.prepare("SELECT j.*, l.pad, l.creator, l.quote, l.tx, l.ts_ms AS launch_ms, l.extras AS lextras FROM snap_jobs j JOIN launches l ON l.chain=j.chain AND l.token=j.token WHERE j.done=0 AND j.due_ms<=? AND j.kind NOT IN ('1m','5m','15m') ORDER BY j.due_ms LIMIT ?"),
  doneJob: db.prepare('UPDATE snap_jobs SET done=? WHERE chain=? AND token=? AND kind=?'),
  snap: db.prepare(`INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?,?,?,?, ?,?,?,?,?,?,?, ?,?,?,?,?,?, ?,?,?,?,?, ?,?,?,?)`),
  out: db.prepare(`INSERT OR REPLACE INTO outcomes VALUES (?,?,?,?,?,?,?, ?,?,?,?,?,?, ?,?,?,?,?,?,?)`),
  devUp: db.prepare(`INSERT INTO dev_wallets (chain,creator,launches,first_seen,last_seen) VALUES (?,?,1,?,?)
     ON CONFLICT(chain,creator) DO UPDATE SET launches=launches+1, last_seen=excluded.last_seen`),
  devPrior: db.prepare('SELECT COUNT(*) n FROM launches WHERE chain=? AND creator=? AND ts_ms<?'),
  mark: db.prepare('INSERT INTO price_marks VALUES (?,?,?,?,?,?)'),
  marks: db.prepare('SELECT MIN(ts_ms) t0, MAX(price_native) peak, MAX(liq_usd) liqmax FROM price_marks WHERE chain=? AND token=?'),
  firstMark: db.prepare('SELECT price_native FROM price_marks WHERE chain=? AND token=? AND price_native>0 ORDER BY ts_ms LIMIT 1'),
  snap1: db.prepare("SELECT dev_sold_pct FROM snapshots WHERE chain=? AND token=? AND checkpoint='15m'"),
  grad: db.prepare("SELECT COUNT(*) n FROM events WHERE chain=? AND token=? AND kind IN ('migration','graduation')"),
};
const devOutcome = (lbl) => db.prepare(`UPDATE dev_wallets SET ${lbl}=${lbl}+1 WHERE chain=? AND creator=?`);
const devOut = Object.fromEntries(['pumped', 'flat', 'dumped', 'rugged', 'unknown'].map((l) => [l, devOutcome(l)]));

module.exports = function start() {
  const s = C.src(NAME);
  s.status = 'up'; s.snapshots = 0; s.outcomes = 0; s.tradeSubs = 0;

  // ---------- rate-limited fetchers ----------
  const gtQ = new C.Throttle(Math.ceil(60000 / GT_PER_MIN), 400);
  const dsQ = new C.Throttle(400, 200);       // DexScreener tokens/v1: 300 req/min; we use << that
  const ipfsQ = new C.Throttle(150, 300, 6); // metadata gateways: 6 parallel (serial fetches with 8s timeouts were the main snapshot-cycle bottleneck)
  const solQ = new C.Throttle(250, 300);
  const rhQ = new C.Throttle(400, 300);
  async function getJSON(url, prov, opts = {}) {
    C.countCall(prov);
    const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'application/json', ...(opts.headers || {}) }, signal: AbortSignal.timeout(opts.timeout || 15000), ...opts });
    if (r.status === 429) { s.rateLimited = (s.rateLimited || 0) + 1; (s.rateLimitedBy ||= {})[prov] = (s.rateLimitedBy[prov] || 0) + 1; s.lastRateLimit = `${C.times().utc} ${prov}`; throw new Error(`${prov} 429`); }
    if (!r.ok) throw new Error(`${prov} HTTP ${r.status}`);
    return r.json();
  }
  async function rpc(url, prov, method, params) {
    const j = await getJSON(url, prov, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
    if (j.error) throw new Error(`${prov} ${JSON.stringify(j.error).slice(0, 120)}`); return j.result;
  }
  const safe = (p) => p.catch((e) => { C.srcErr(NAME, e); return null; });

  // ---------- PumpPortal trade stream (free; same single socket) ----------
  const live = new Map(); // mint -> stats (persisted to live_stats every 20s; restored on restart)
  const LIVE_MS = 16 * 60e3;
  const pxOf = (x) => (x.vSolInBondingCurve && x.vTokensInBondingCurve ? x.vSolInBondingCurve / x.vTokensInBondingCurve : null);
  const lsPut = db.prepare('INSERT OR REPLACE INTO live_stats VALUES (?,?,?,?)'), lsGet = db.prepare('SELECT * FROM live_stats WHERE mint=?');
  const ser = (st) => JSON.stringify({ ...st, buyers: [...st.buyers], px: undefined });
  const de = (row) => { const o = JSON.parse(row.data); o.buyers = new Set(o.buyers); o.px = pxOf; o.restored = true; return o; };
  function loadLive(mint) { const r = lsGet.get(mint); return r ? de(r) : null; }
  function persistLive() { const now = Date.now(); db.exec('BEGIN IMMEDIATE'); try { for (const [m, st] of live) lsPut.run(m, st.t0, ser(st), now); db.exec('COMMIT'); } catch (e) { try { db.exec('ROLLBACK'); } catch {} throw e; } // one txn (was ~300 autocommits / 20 s)
    db.prepare('DELETE FROM live_stats WHERE t0 < ?').run(now - 48 * 3600e3); }
  setInterval(() => { try { persistLive(); } catch (e) { C.srcErr(NAME, e); } }, 20e3);
  process.on('exit', () => { try { persistLive(); } catch {} });
  // restore still-live trackers after restart and resubscribe (on the single PumpPortal socket, at pp:open)
  for (const r of db.prepare('SELECT * FROM live_stats WHERE t0 > ?').all(Date.now() - LIVE_MS)) {
    live.set(r.mint, de(r)); C.ppWant(r.mint, 'snap');
    setTimeout(() => { live.delete(r.mint); C.ppRelease(r.mint, 'snap'); }, r.t0 + LIVE_MS - Date.now());
  }
  s.restoredLive = live.size; C.liveStats = live; // read-only view for sources/scanner.js (buyers/early3/dev per mint, first 30 min)
  function subTrades(m) {
    if (live.size >= MAX_TRADE_SUBS) { s.tradeSubsSkipped = (s.tradeSubsSkipped || 0) + 1; return; }
    const st = { t0: Date.now(), dev: m.traderPublicKey, devTokens: Number(m.initialBuy || 0), devBought: Number(m.initialBuy || 0), devSold: 0,
      buys: 0, sells: 0, early3: 0, early10: 0, buyers: new Set(), lastMcSol: m.marketCapSol, peakMcSol: m.marketCapSol, lastPx: null, peakPx: null,
      supply: Prices.pumpSupply(m.is_mayhem_mode === true), createSig: m.signature || null, initBuy: Number(m.initialBuy || 0), initSeen: false, devSellMs: null };
    st.lastPx = st.peakPx = pxOf(m); st.firstPx = st.lastPx; st.px = pxOf;
    live.set(m.mint, st);
    if (st.firstPx) q.mark.run('solana', m.mint, Date.now(), st.firstPx, null, 'pp-create');
    C.ppWant(m.mint, 'snap');
    s.tradeSubs = live.size;
    setTimeout(() => { live.delete(m.mint); C.ppRelease(m.mint, 'snap'); s.tradeSubs = live.size; }, LIVE_MS);
  }
  C.bus.on('pp:create', (m) => { try { subTrades(m); } catch (e) { C.srcErr(NAME, e); } });
  C.bus.on('pp:trade', (t) => {
    const st = live.get(t.mint); if (!st) return; st.gotTrades = true;
    const dt = Date.now() - st.t0, isDev = t.traderPublicKey === st.dev, amt = Number(t.tokenAmount || 0);
    // the dev's initial buy is already in st (create's initialBuy); the on-chain feed (pumpchain) ALSO emits it as a trade of the create tx
    // -> counted twice: devBought = 2x, so a dev who sold everything showed dev_sold_pct exactly 50% (3.6k coins/day) and dev_pct was inflated
    const dupInit = isDev && t.txType === 'buy' && !st.initSeen && st.initBuy > 0 && ((st.createSig && t.signature === st.createSig) || (dt < 15000 && Math.abs(amt - st.initBuy) <= 1e-6 * st.initBuy + 1e-6));
    if (dupInit) st.initSeen = true;
    if (t.txType === 'buy') { st.buys++; st.buyers.add(t.traderPublicKey); if (!isDev) { if (dt < 3000) st.early3++; if (dt < 10000) st.early10++; } if (isDev && !dupInit) { st.devTokens += amt; st.devBought += amt; } }
    else { st.sells++; if (isDev) { st.devTokens -= amt; st.devSold += amt; if (!st.devSellMs) st.devSellMs = t._ts || Date.now(); } }
    const p = st.px(t); if (p) { st.lastPx = p; if (p > (st.peakPx || 0)) { st.peakPx = p; } }
    st.lastMcSol = t.marketCapSol;
  });
  // keep peak marks from the stream once a minute (cheap, local)
  setInterval(() => { const now = Date.now(); for (const [mint, st] of live) if (st.peakPx && st.peakPx !== st.markedPeak) { try { q.mark.run('solana', mint, now, st.peakPx, null, 'pp-peak'); st.markedPeak = st.peakPx; } catch (e) { C.srcErr('snapshotter', e); break; } } }, 60e3); // 10-31: a locked DB no longer throws out of the timer (uncaught 2026-10-30 23:42 Dubai); unmarked peaks retry next minute

  // ---------- scheduling ----------
  C.bus.on('launch', (r) => {
    try {
      if (r.chain === 'robinhood' && String(r.token).includes('/')) return; // pair-only v4 rows: no single token
      if (r.pad === 'pons-v1' && !/^0x[0-9a-f]{40}$/.test(r.token)) return;
      const t = r.ms || Date.now();
      if (r.chain === 'solana' && r.extras?.uri) socials(r.extras.uri).then((m) => { if (m && !m.error) C.bus.emit('launch-meta', { chain: r.chain, token: r.token, pad: r.pad, ms: t, meta: m }); }).catch(() => {}); // prefetch metadata (socials) in the background; scanner stores it
      const deep = r.pad === 'pump.fun' ? (Math.random() < PUMP_DEEP_SAMPLE ? 1 : 0) : 1;
      for (const [k, d] of Object.entries(SNAP)) q.job.run(r.chain, r.token, k, t + d, deep);
      for (const [k, d] of Object.entries(OUT)) q.job.run(r.chain, r.token, k, t + d, deep);
      if (r.creator) q.devUp.run(r.chain, r.creator, C.times(t).utc, C.times(t).utc);
    } catch (e) { C.srcErr(NAME, e); }
  });

  // ---------- data getters ----------
  const padQ = db.prepare("SELECT pad FROM launches WHERE chain='solana' AND token=?"), isPump = (t) => padQ.get(t)?.pad === 'pump.fun';
  async function dsBatch(chain, tokens) { // -> Map token -> best pair
    const out = new Map();
    for (let i = 0; i < tokens.length; i += 30) {
      const chunk = tokens.slice(i, i + 30);
      const arr = await dsQ.push(() => getJSON(`https://api.dexscreener.com/tokens/v1/${DS_CHAIN[chain]}/${chunk.join(',')}`, 'dexscreener').catch((e) => { C.srcErr(NAME, e); return []; }));
      for (const p of arr || []) {
        const k = chain === 'robinhood' ? p.baseToken.address.toLowerCase() : p.baseToken.address;
        if (chain === 'solana' && isPump(k)) continue; // pump.fun: canonical pool / curve pair only (below)
        const cur = out.get(k); const score = (x) => (x.liquidity?.usd || 0) + (x.volume?.h24 || 0) / 100;
        if (!cur || score(p) > score(cur)) out.set(k, p);
      }
      if (chain === 'solana') for (const t of chunk) if (isPump(t)) { const p = Prices.dsPumpPair(arr, t); if (p) out.set(t, p); }
    }
    return out;
  }
  let gtPauseUntil = 0;
  const gtInfo = (chain, token) => (Date.now() < gtPauseUntil || gtQ.q.length >= GT_MAX_Q) ? Promise.resolve((s.gtSkipped = (s.gtSkipped || 0) + 1, null)) : gtQ.push(() => getJSON(`https://api.geckoterminal.com/api/v2/networks/${GT_NET[chain]}/tokens/${token}/info`, 'geckoterminal', { hgPriority: 'low' }).then((j) => j.data?.attributes).catch((e) => { if (e.lowPrio) { s.gtLowSkipped = (s.gtLowSkipped || 0) + 1; return null; } if (/429/.test(e.message)) { gtPauseUntil = Date.now() + 60000; return null; } if (!/404/.test(e.message)) C.srcErr(NAME, e); return null; }));
  const metaCache = new Map();
  // ipfs.io answers 429 to this server for ~all requests (65% of 1m snapshots had 'metadata fetch failed' -> socials/Telegram missing).
  // Pinata's pump.fun gateway serves the same CIDs (5/6 ok, ~0.15 s; checked 2026-10-11); public Pinata as fallback. Paced by hostguard.
  const IPFS_GW = ['https://pump.mypinata.cloud/ipfs/', 'https://gateway.pinata.cloud/ipfs/', 'https://ipfs.io/ipfs/'];
  const ipfsUrls = (uri) => { const m = String(uri).match(/^(?:ipfs:\/\/|https?:\/\/[^/]+\/ipfs\/)(.+)$/); return m ? IPFS_GW.map((g) => g + m[1]) : [uri]; };
  // fetched once per URI in the background (prefetched at launch); a snapshot waits at most `waitMs` for it - awaiting 3 gateways x 8 s
  // inside the 1m job backed the ipfs queue up and stalled snapshot cycles (2026-10-11 09:27Z job timeouts, stage=soc)
  const metaInflight = new Map();
  function socials(uri, waitMs) {
    if (!uri) return Promise.resolve(null); if (metaCache.has(uri)) return Promise.resolve(metaCache.get(uri));
    let p = metaInflight.get(uri);
    if (!p) { p = fetchMeta(uri).finally(() => metaInflight.delete(uri)); metaInflight.set(uri, p); }
    return waitMs ? Promise.race([p, new Promise((r) => setTimeout(() => r(null), waitMs))]) : p;
  }
  async function fetchMeta(uri) {
    let j = null;
    for (const u of ipfsUrls(uri)) { j = await ipfsQ.push(() => getJSON(u, 'metadata', { timeout: 6000 }).catch(() => null)); if (j) break; }
    const blob = j ? JSON.stringify(j) : '';
    const pick = (re) => (blob.match(re) || [null])[0];
    const r = j ? { twitter: j.twitter || pick(/https?:\/\/(x|twitter)\.com\/[^"\s]+/), telegram: j.telegram || pick(/https?:\/\/(t|telegram)\.me\/[^"\s]+/),
      website: j.website || (j.extensions && j.extensions.website) || null, description: (j.description || '').slice(0, 280) } : { error: 'metadata fetch failed' };
    if (j) { metaCache.set(uri, r); if (metaCache.size > 3000) metaCache.delete(metaCache.keys().next().value); } else s.metaFail = (s.metaFail || 0) + 1; // failures are not cached
    return r;
  }
  // top-10 holder share (excl. the bonding curve and the canonical PumpSwap pool, which hold the unsold/LP supply) via
  // getTokenLargestAccounts + owners; GeckoTerminal token info (the only free holder source) is starved by the shared ~10-30/min GT
  // budget (143 of 23k 5m snapshots had it). Helius free tier: capped per day (TOP10_DAILY lookups = 2 calls each) so pumpchain's
  // failover budget is untouched; public RPC answers 429 to getTokenLargestAccounts.
  const TOP10_DAILY = env('TOP10_DAILY', 2500); let t10 = { day: '', n: 0 };
  async function solTop10(mint, quoteMint, supplyUi) {
    const d = new Date().toISOString().slice(0, 10); if (t10.day !== d) t10 = { day: d, n: 0 }; if (t10.n >= TOP10_DAILY) { s.top10Capped = (s.top10Capped || 0) + 1; return null; } t10.n++; s.top10Today = t10.n;
    const prov = process.env.HELIUS_API_KEY ? 'helius' : 'solana-public';
    const la = await solQ.push(() => rpc(HELIUS, prov, 'getTokenLargestAccounts', [mint]).catch(() => null)); if (!la?.value?.length) return null;
    const accts = la.value.slice(0, 13), own = await solQ.push(() => rpc(HELIUS, prov, 'getMultipleAccounts', [accts.map((a) => a.address), { encoding: 'jsonParsed' }]).catch(() => null)); if (!own?.value) return null;
    const skip = new Set([Prices.pumpBondingCurve(mint), Prices.pumpCanonicalPool(mint, quoteMint || Prices.WSOL)].filter(Boolean));
    const top = accts.filter((a, i) => !skip.has(own.value[i]?.data?.parsed?.info?.owner)).slice(0, 10).reduce((x, a) => x + Number(a.uiAmount || 0), 0);
    return supplyUi > 0 ? (100 * top) / supplyUi : null;
  }
  async function solDevPct(mint, owner) {
    const [supply, accts] = await Promise.all([
      solQ.push(() => rpc(HELIUS, process.env.HELIUS_API_KEY ? 'helius' : 'solana-public', 'getTokenSupply', [mint]).catch(() => null)),
      solQ.push(() => rpc(HELIUS, process.env.HELIUS_API_KEY ? 'helius' : 'solana-public', 'getTokenAccountsByOwner', [owner, { mint }, { encoding: 'jsonParsed' }]).catch(() => null))]);
    if (!supply || !accts) return null;
    const bal = accts.value.reduce((a, x) => a + Number(x.account.data.parsed.info.tokenAmount.uiAmount || 0), 0);
    return supply.value.uiAmount ? (100 * bal) / supply.value.uiAmount : null;
  }
  async function rhDevPct(token, owner) {
    const call = (data) => rhQ.push(() => rpc(RH_RPC, process.env.ALCHEMY_KEY ? 'alchemy-rh' : 'rh-public', 'eth_call', [{ to: token, data }, 'latest']).catch(() => null));
    const ts = await call('0x18160ddd'); const bal = await call('0x70a08231' + owner.slice(2).padStart(64, '0'));
    if (!ts || !bal || BigInt(ts) === 0n) return null;
    return Number((BigInt(bal) * 1000000n) / BigInt(ts)) / 10000;
  }

  // ---------- curve pricing (pons-v2 / doppler / launchlab) + DS fallback ----------
  async function curveBatch(js) {
    // cap at 15s: the curve reader shares RH/Helius throttles with the candle poller and a slow RH multicall stalled whole snapshot cycles (~60s)
    const to = new Promise((r) => setTimeout(() => { s.curveTimeouts = (s.curveTimeouts || 0) + 1; r(new Map()); }, 15000));
    try { return await Promise.race([to, curves.priceBatch(js.map((j) => ({ chain: j.chain, pad: j.pad, token: j.token, quote: j.quote, tx: j.tx, extras: j.lextras, ts_ms: j.launch_ms })))]); }
    catch (e) { C.srcErr(NAME, e); return new Map(); }
  }
  // Prefer DexScreener once the token trades on a real DEX (graduated) or when no curve price; else curve.
  function choosePrice(dsP, cp) {
    if (dsP && (!cp || cp.price_native == null || cp.graduated || !CURVE_DEX.has(dsP.dexId))) return dsP;
    if (cp && cp.price_native != null) return { priceNative: cp.price_native, priceUsd: cp.price_usd, marketCap: cp.mcap_usd, liquidity: { usd: cp.liq_usd }, dexId: cp.src, curve: cp };
    return dsP || null;
  }
  // pump.fun mcap = price x program supply (1B; Mayhem 2B) - DexScreener's marketCap assumes 1B for Mayhem coins
  const snapMcap = (j, lx, p) => (j.pad === 'pump.fun' && Number(p?.priceUsd) > 0 ? Number(p.priceUsd) * Prices.pumpSupply(lx.is_mayhem_mode === true) : p?.marketCap ?? p?.fdv ?? null);
  // a snapshot job whose await never settles froze the whole scheduler (busy stayed true: 0 snapshots 09:12-09:23Z after a restart).
  // Each job is capped at 120 s (counted, stage logged); the scheduler also resets itself after 5 min busy.
  const jobGuard = (j, fn) => { let to; return Promise.race([fn().finally(() => clearTimeout(to)), new Promise((r) => { to = setTimeout(() => {
    s.jobTimeouts = (s.jobTimeouts || 0) + 1; s.lastJobTimeout = `${C.times().utc} ${j.chain}/${j.token} ${j.kind} stage=${j._st || '?'}`; if (s.jobTimeouts <= 20) C.log(`[${NAME}] job timeout ${s.lastJobTimeout}`); r(); }, 120e3); })]); };
  // ---------- job processing ----------
  async function doSnapshots(jobs) {
    const byChain = {}; for (const j of jobs) (byChain[j.chain] ||= []).push(j);
    for (const [chain, js] of Object.entries(byChain)) {
      const P = (s.prof ||= {}), tm = (k, t) => { P[k] = (P[k] || 0) + Date.now() - t; }; let T = Date.now();
      const ds0 = await dsBatch(chain, js.map((j) => j.token)), ds = new Map();
      for (const j of js) { const p = ds0.get(j.token); if (p) { const n = await curves.dsNormalize(p, chain, j.quote); if (n) ds.set(j.token, n); else s.dsUnconvertible = (s.dsUnconvertible || 0) + 1; } }
      tm('ds', T); T = Date.now();
      const cv = await curveBatch(js); tm('curve', T); T = Date.now();
      // per-job enrichment runs concurrently: GT/IPFS/RPC calls are serialized by their own throttles, so one slow GT call
      // (10/min) no longer blocks every other job in the batch (this was the cause of the snapshot backlog)
      await Promise.all(js.map((j) => jobGuard(j, async () => {
        try {
          const lx = JSON.parse(j.lextras || '{}'), st0 = live.get(j.token) || loadLive(j.token), st = st0 && st0.gotTrades ? st0 : null, cp = cv.get(j.token);
          const p = choosePrice(ds.get(j.token), cp), src = { ds: !!p?.pairAddress, curve: cp?.src || null };
          let price = p ? Number(p.priceNative) || null : null; if (!price && st?.lastPx) { price = st.lastPx; src.pp = true; }
          if (price) q.mark.run(chain, j.token, Date.now(), price, p?.liquidity?.usd ?? null, src.ds ? 'ds' : src.curve || 'pp');
          const deep = j.deep || j.kind === '1m' && j.pad !== 'pump.fun';
          let gt = null, devPct = null, soc = null;
          // GT holder lookups: random 20% sample OR any coin that is actually trading (mcap >= $15k) at 5m/15m - the random sample spent the
          // scarce GT budget on dead coins while the coins that matter had no holders/top10
          const mcNow = snapMcap(j, lx, p), hot = mcNow != null && mcNow >= HOT_MCAP;
          { const t = Date.now(); if ((j.deep || hot) && j.kind !== '1m') { j._st = 'gt'; gt = await gtInfo(chain, j.token); } tm('gt', t); }
          let top10 = gt?.holders?.distribution_percentage?.top_10 != null ? Number(gt.holders.distribution_percentage.top_10) : null;
          if (top10 == null && chain === 'solana' && j.pad === 'pump.fun' && j.kind !== '1m' && (j.deep || hot)) { const t = Date.now(); j._st = 'top10'; top10 = await solTop10(j.token, lx.quote_mint, Prices.pumpSupply(lx.is_mayhem_mode === true)).catch(() => null); tm('top10', t); }
          if (j.kind === '1m' || j.kind === '15m') {
            if (st) devPct = (100 * st.devTokens) / st.supply;
            else if (j.creator && chain === 'solana' && j.deep) { j._st = 'devsol'; devPct = await solDevPct(j.token, j.creator); }
            else if (j.creator && chain === 'robinhood') { j._st = 'devrh'; devPct = await rhDevPct(j.token, j.creator); }
          }
          const tS = Date.now(); if (chain === 'solana') { j._st = 'soc'; soc = j.kind === '1m' ? await socials(lx.uri, 4000) : metaCache.get(lx.uri) || null; if (soc?.error) soc = j.kind === '1m' ? soc : null; } j._st = 'write';
          tm('soc', tS); if (!soc && gt) soc = { twitter: gt.twitter_handle || null, telegram: gt.telegram_handle || null, website: (gt.websites || [])[0] || null, src: 'gt' };
          if (!soc && p?.info) soc = { twitter: (p.info.socials || []).find((x) => x.type === 'twitter')?.url || null, telegram: (p.info.socials || []).find((x) => x.type === 'telegram')?.url || null, website: (p.info.websites || [])[0]?.url || null, src: 'ds' };
          const prior = j.creator ? q.devPrior.get(chain, j.creator, j.launch_ms).n : null;
          const t = C.times();
          q.snap.run(chain, j.token, j.pad, j.kind, t.utc, t.dubai, t.ms,
            price, p ? Number(p.priceUsd) || null : null, snapMcap(j, lx, p), p?.liquidity?.usd ?? null,
            gt?.holders?.count ?? null, top10, devPct,
            st ? st.early3 : null, st ? st.early10 : null, st ? st.buys : p?.txns?.h1?.buys ?? null, st ? st.sells : p?.txns?.h1?.sells ?? null,
            st ? st.buyers.size : null, st && st.devBought ? (100 * st.devSold) / st.devBought : null,
            soc ? JSON.stringify(soc) : null, soc ? +!!soc.twitter : null, soc ? +!!soc.telegram : null, soc ? +!!soc.website : null, prior,
            p?.dexId ?? null, j.deep, JSON.stringify({ ...src, gt: !!gt }),
            JSON.stringify({ mcapSol: st?.lastMcSol, peakPxStream: st?.peakPx, pair: p?.pairAddress, vol: p?.volume, deepFlag: deep }));
          // job finished late beyond the staleness rule (waited on throttles) -> mark 3 like a dropped job would be
          q.doneJob.run(Date.now() - j.due_ms > Math.max(300e3, 2 * SNAP[j.kind]) ? 4 : 1, chain, j.token, j.kind); s.snapshots++;
        } catch (e) { C.srcErr(NAME, e); q.doneJob.run(2, j.chain, j.token, j.kind); }
      }))); tm('jobs', T);
    }
  }
  function label(r, liqPulled, devSoldPct) {
    if (liqPulled || (devSoldPct != null && devSoldPct >= TH.rugDevSoldPct && r != null && r <= TH.rugRet)) return 'rugged';
    if (r == null) return 'unknown';
    if (r >= TH.pumped) return 'pumped';
    if (r <= TH.dumped) return 'dumped';
    return 'flat';
  }
  async function doOutcomes(jobs) {
    const byChain = {}; for (const j of jobs) (byChain[j.chain] ||= []).push(j);
    for (const [chain, js] of Object.entries(byChain)) {
      const ds0 = await dsBatch(chain, js.map((j) => j.token)), ds = new Map();
      for (const j of js) { const p = ds0.get(j.token); if (p) { const n = await curves.dsNormalize(p, chain, j.quote); if (n) ds.set(j.token, n); else s.dsUnconvertible = (s.dsUnconvertible || 0) + 1; } }
      const cv = await curveBatch(js);
      for (const j of js) {
        try {
          const cp = cv.get(j.token), p = choosePrice(ds.get(j.token), cp), price = p ? Number(p.priceNative) : null, liq = p?.liquidity?.usd ?? null;
          if (price) q.mark.run(chain, j.token, Date.now(), price, liq, 'ds-outcome');
          const m = q.marks.get(chain, j.token), p0 = q.firstMark.get(chain, j.token)?.price_native ?? null;
          const peak = m?.peak ?? null, liqMax = m?.liqmax ?? null;
          const liqPulled = liqMax > 1000 && liq != null && liq < TH.rugLiqDrop * liqMax ? 1 : 0;
          const grad = q.grad.get(chain, j.token).n > 0 || cp?.graduated || (p?.pairAddress && !CURVE_DEX.has(p.dexId)) ? 1 : 0;
          const r = price && p0 ? price / p0 : null;
          const lbl = label(r, liqPulled, q.snap1.get(chain, j.token)?.dev_sold_pct ?? null);
          const t = C.times();
          q.out.run(chain, j.token, j.pad, j.kind, t.utc, t.dubai, t.ms, price, p ? Number(p.priceUsd) || null : null, p0, peak,
            r, price && peak ? price / peak : null, liq, liqMax, liqPulled, grad, p?.dexId ?? null, lbl,
            JSON.stringify({ pair: p?.pairAddress, mcap: p?.marketCap, txns: p?.txns?.h24 }));
          if (j.kind === '24h' && j.creator) devOut[lbl].run(chain, j.creator);
          q.doneJob.run(1, chain, j.token, j.kind); s.outcomes++;
        } catch (e) { C.srcErr(NAME, e); q.doneJob.run(2, j.chain, j.token, j.kind); }
      }
    }
  }
  let busy = false, busySince = 0, phase = '';
  setInterval(async () => {
    if (busy) { if (Date.now() - busySince > 120e3) { s.cycleResets = (s.cycleResets || 0) + 1; C.log(`[${NAME}] cycle stuck ${Math.round((Date.now() - busySince) / 1e3)}s in ${phase} -> reset`); busy = false; } return; }
    busy = true; busySince = Date.now(); phase = 'start';
    try {
      const now = Date.now(), t0 = now;
      // 1) bulk-drop stale snapshot jobs (staleness rule: > max(5 min, 2x checkpoint) late) - one indexed UPDATE, no row loop
      let dropped = 0; for (const [k, d] of Object.entries(SNAP)) dropped += Number(q.dropStale.run(k, now - Math.max(300e3, 2 * d)).changes);
      // 10-15: outcome labels are lateness-tolerant but not unbounded: expire an outcome job that is far past its horizon (after a long
      // outage the backlog was re-labelled hours late with prices that no longer describe that horizon) -> done=3 like stale snapshots
      for (const [k, late] of [['1h', 3 * 3600e3], ['6h', 12 * 3600e3], ['24h', 36 * 3600e3]]) dropped += Number(q.dropStale.run(k, now - late).changes);
      s.staleDropped = (s.staleDropped || 0) + dropped;
      // 2) priority: snapshot checkpoints (time-critical, freshest first) before outcome labels (tolerant of lateness)
      const snaps = q.dueSnaps.all(now, SNAP_BATCH), outs = q.dueOuts.all(now, Math.max(200, SNAP_BATCH - snaps.length));
      phase = 'snaps'; if (snaps.length) await doSnapshots(snaps);
      phase = 'outs'; if (outs.length) await doOutcomes(outs);
      s.cycle = { ms: Date.now() - t0, snaps: snaps.length, outs: outs.length, dropped };
      s.overdue = db.prepare('SELECT COUNT(*) n FROM snap_jobs WHERE done=0 AND due_ms<=?').get(Date.now()).n; // real backlog (pendingJobs includes future 6h/24h jobs)
      s.lastActivity = C.times().utc; s.pendingJobs = db.prepare('SELECT COUNT(*) n FROM snap_jobs WHERE done=0').get().n;
      s.throttleTimeouts = [gtQ, dsQ, ipfsQ, solQ, rhQ].reduce((a, x) => a + (x.timeouts || 0), 0); s.queues = { gt: gtQ.q.length, ds: dsQ.q.length, ipfs: ipfsQ.q.length, sol: solQ.q.length, rh: rhQ.q.length, gtDropped: gtQ.dropped };
    } catch (e) { C.srcErr(NAME, e); }
    busy = false;
  }, 5000);
};

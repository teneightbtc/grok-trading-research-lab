'use strict';
// Robinhood chain (4663) launch pads via eth_getLogs polling with adaptive window + persisted cursor.
const C = require('../lib/common'); require('../lib/hostguard'); // per-host pacing + circuit breaker for all fetch()
const NAME = 'robinhood';
const KEY = process.env.ALCHEMY_KEY;
const RH = require('../lib/rhrpc');
const UA = 'Mozilla/5.0 (launch-monitor/1.0)';

const A = {
  ponsV2: '0x7ed598bcef8bd9edd8c97a195c6d13f40801ec7e',
  ponsV1: '0xa5aab3f0c6eeadf30ef1d3eb997108e976351feb',
  airlock: '0xeb7c034704ef8dcd2d32324c1545f62fb4ad0862',
  pm: '0x8366a39cc670b4001a1121b8f6a443a643e40951',
  // torchpad.fun factory: verified 2026-10-11 from TORCH 0x000050e1..1111 creation tx 0x7eec1e8d.. (block 85204501, tx.to = factory, 44.9 KB code);
  // emits TokenCreated(token indexed, creator indexed; data word0 = v4 poolId). Its pools use hooks=0 (ignored by the v4 Initialize path).
  torch: '0x7891ea889899928afe637e4cca8106188427776a',
};
const T = {
  ponsLaunched: '0x8d4aad4953d0ca700d468f3753aa14432d1b35b43ec6409f051fb6aa43a89607',
  dopplerCreate: '0x68ff1cfcdcf76864161555fc0de1878d8f83ec6949bf351df74d8a4a1a2679ab',
  v4Initialize: '0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438',
  torchCreated: '0xea6baf14ec1f4c08d18114c1eea0e6a2a018eef994f9db19ea8a41526e49d28c',
  // Pons V2 curve trades (verified 2026-10-12 on curve 0x83ac..a616 / token 0x8e3e..8aaf: 133 + 41 events, topics = [sig, sender, recipient])
  // Buy data: [quoteIn, tokensOut, fee, 0]; Sell data: [tokensIn, quoteOut, fee, 0]
  ponsBuy: '0xec36bf571f136799e8dc0b0b8bea4b04d8bd3d43de838aab0d5fc21d4cbfc455',
  ponsSell: '0x8113d738abdcb6b38357e9d53a54a7157861a09031b453651f0fe7fe151f59df',
};
const INTEGRATOR = 'ae478d7652b1ca5da070aa8563fce1570b420db5';
const HOOKS = {
  '0x48b8f6ad3a1b4aa477314c9a23035b8f84dde8cc': 'clanker',
  '0xe5e702641ea86f4ae6cc3cdaed2b886f976be044': 'pons-graduation',
  '0x4e3468951d49f2eea976ed0d6e75ffcb44a9a544': 'doppler-hook',
};
const hookLabel = (h) => HOOKS[h] || (h.startsWith('0xfcd18241') && h.endsWith('15c7') ? 'staccladder' : `v4-hook:${h}`);
const ZERO = '0x0000000000000000000000000000000000000000';
const word = (data, i) => '0x' + data.slice(2 + 64 * i, 2 + 64 * (i + 1));
const addr = (w) => '0x' + w.slice(-40).toLowerCase();
const uint = (w) => BigInt(w).toString();

module.exports = function start() {
  const s = C.src(NAME);
  s.note = KEY ? 'provider=alchemy' : 'provider=public rpc.mainnet.chain.robinhood.com';
  s.hooksSeen = {};
  const state = C.loadState();
  let win = 2000; const MAXWIN = KEY ? 50000 : 10000, MAXBACKFILL = Number(process.env.RH_MAX_BACKFILL || 300000);
  const callQ = new C.Throttle(500, 2000);
  // public RPC: poll every 12 s (launch latency is irrelevant for labels; 3 s polling was ~60 req/min alone)
  // Alchemy CU budget (lib/rhrpc.js): a poll = blockNumber(10) + batched 2x eth_getLogs(150) = 160 CU -> 60 s = 230k CU/day.
  // Launch times come from the log's blockTimestamp, so the poll interval doesn't skew them. Public-only: 12 s (no CU cost).
  const POLL_MS = Number(process.env.RH_POLL_MS || (KEY ? 60000 : 12000));

  async function rpc(method, params) {
    const j = await RH.post({ jsonrpc: '2.0', id: 1, method, params }, [method]);
    if (j.error) { const e = new Error(JSON.stringify(j.error).slice(0, 200)); e.rpc = true; throw e; } return j.result;
  }
  function decStr(hex) {
    if (!hex || hex === '0x') return null;
    try { const b = Buffer.from(hex.slice(2), 'hex');
      if (b.length >= 64) { const len = Number(BigInt('0x' + b.slice(32, 64).toString('hex'))); if (len < 200) return b.slice(64, 64 + len).toString('utf8'); }
      return b.toString('utf8').replace(/\0/g, '').trim() || null; } catch { return null; }
  }
  function enrich(token) {
    callQ.push(async () => {
      try { const n = await rpc('eth_call', [{ to: token, data: '0x06fdde03' }, 'latest']).catch(() => null); await C.sleep(250);
        const sy = await rpc('eth_call', [{ to: token, data: '0x95d89b41' }, 'latest']).catch(() => null);
        C.setNameSymbol('robinhood', token, decStr(n), decStr(sy)); } catch {}
    });
  }
  async function txInfo(hash) {
    try { const t = await rpc('eth_getTransactionByHash', [hash]); return t; } catch { return null; }
  }

  async function handle(l) {
    const t0 = l.topics[0], a = l.address.toLowerCase(), bts = l.blockTimestamp ? parseInt(l.blockTimestamp, 16) * 1000 : null;
    const base = { chain: 'robinhood', source: NAME, tx: l.transactionHash, ...(bts ? { ms: bts } : {}) }; // on-chain time, not poll time
    const ex = { block: parseInt(l.blockNumber, 16), logIndex: parseInt(l.logIndex, 16), address: a };
    if (a === A.ponsV2 && t0 === T.ponsLaunched) {
      const token = addr(l.topics[1]);
      if (C.recordLaunch({ ...base, pad: 'pons-v2', token, creator: addr(l.topics[3]), quote: addr(word(l.data, 0)),
        extras: { ...ex, curve: addr(l.topics[2]), launchConfigId: uint(word(l.data, 1)), graduationThreshold: uint(word(l.data, 2)) } })) enrich(token);
    } else if (a === A.ponsV1) {
      // V1 ABI unverified: log every event; treat topics[1] as candidate token if it looks like an address.
      const cand = l.topics[1] && /^0x0{24}/.test(l.topics[1]) ? addr(l.topics[1]) : `${l.transactionHash}:${ex.logIndex}`;
      if (C.recordLaunch({ ...base, pad: 'pons-v1', token: cand, creator: l.topics[3] ? addr(l.topics[3]) : null,
        extras: { ...ex, topics: l.topics, data: l.data, unverifiedAbi: true } }) && cand.startsWith('0x') && cand.length === 42) enrich(cand);
    } else if (a === A.airlock && t0 === T.dopplerCreate) {
      const token = addr(word(l.data, 0)); const tx = await txInfo(l.transactionHash);
      const input = (tx?.input || '').toLowerCase();
      if (C.recordLaunch({ ...base, pad: 'doppler', token, creator: tx?.from?.toLowerCase() ?? null, quote: addr(l.topics[1]),
        extras: { ...ex, initializer: addr(word(l.data, 1)), poolOrHook: addr(word(l.data, 2)), txFrom: tx?.from, txTo: tx?.to,
          integrator: input.includes(INTEGRATOR) ? '0x' + INTEGRATOR : null, note: input.includes(INTEGRATOR) ? 'integrator 0xae47…0db5 (possibly bankr)' : null } })) enrich(token);
    } else if (a === A.torch && t0 === T.torchCreated) {
      const token = addr(l.topics[1]);
      if (C.recordLaunch({ ...base, pad: 'torchpad', token, creator: addr(l.topics[2]), quote: 'ETH', extras: { ...ex, poolId: word(l.data, 0) } })) enrich(token);
    } else if (a === A.pm && t0 === T.v4Initialize) {
      const c0 = addr(l.topics[2]), c1 = addr(l.topics[3]), hooks = addr(word(l.data, 2));
      if (hooks === ZERO) return;
      const label = hookLabel(hooks); s.hooksSeen[hooks] = (s.hooksSeen[hooks] || 0) + 1;
      if (label === 'doppler-hook') return; // duplicate of Airlock Create
      const token = c0 === ZERO ? c1 : `${c0}/${c1}`; // native-ETH pair => currency1 is the token; else store pair (both in extras)
      const pex = { ...ex, poolId: l.topics[1], currency0: c0, currency1: c1, hooks, fee: uint(word(l.data, 0)), tickSpacing: Number(BigInt.asIntN(24, BigInt(word(l.data, 1)))) };
      if (label === 'pons-graduation') { C.recordEvent({ ...base, kind: 'graduation', pad: 'pons', token: c0 === ZERO ? c1 : `${c0}/${c1}`, extras: pex }); return; }
      if (C.recordLaunch({ ...base, pad: label, token, quote: c0 === ZERO ? 'ETH' : null, extras: pex })) { if (c0 === ZERO) enrich(c1); }
    }
  }

  // JSON-RPC batch: one HTTP request for several calls (the public RPC's Cloudflare WAF limits HTTP requests, not calls;
  // ~100 req/min from 3 s polling x 3 calls + curves tripped 403-html blocks every 20-70 s). Per-item errors are thrown.
  async function rpcBatch(calls) {
    const j = await RH.post(calls.map(([method, params], i) => ({ jsonrpc: '2.0', id: i + 1, method, params })), calls.map((c) => c[0]));
    if (!Array.isArray(j)) throw new Error(`batch: non-array reply ${JSON.stringify(j).slice(0, 150)}`);
    const by = new Map(j.map((x) => [x.id, x]));
    return calls.map((_, i) => { const x = by.get(i + 1); if (!x || x.error) { const e = new Error(JSON.stringify(x?.error || 'missing batch item').slice(0, 200)); e.rpc = true; throw e; } return x.result; });
  }
  // ---- Pons curve trades -> 'pad:trade' (candles: buys/sells/unique buyers/volume) ----
  const ponsCurves = new Map(); let ponsLoaded = 0; const blockTs = new Map();
  const ponsQ = C.db.prepare("SELECT c.token, c.addr, c.meta, l.ts_ms, l.creator FROM curve_info c JOIN launches l ON l.chain=c.chain AND l.token=c.token WHERE c.chain='robinhood' AND c.kind='pons' AND l.ts_ms > ?");
  function ponsTrades(logs) {
    if (Date.now() - ponsLoaded > 60e3) { for (const r of ponsQ.all(Date.now() - 3 * 86400e3)) { let m = {}; try { m = JSON.parse(r.meta || '{}'); } catch {} ponsCurves.set(String(r.addr).toLowerCase(), { token: r.token, dec: m.decimals ?? 18, qdec: m.quoteDecimals ?? 18, t0: r.ts_ms }); } ponsLoaded = Date.now(); }
    for (const l of logs || []) {
      const c = ponsCurves.get(String(l.address).toLowerCase()); if (!c) { s.ponsTradesUnknownCurve = (s.ponsTradesUnknownCurve || 0) + 1; continue; }
      const buy = l.topics[0] === T.ponsBuy, w0 = BigInt(word(l.data, 0)), w1 = BigInt(word(l.data, 1));
      const tokens = Number(buy ? w1 : w0) / 10 ** c.dec, quote = Number(buy ? w0 : w1) / 10 ** c.qdec;
      const ts = l.blockTimestamp ? parseInt(l.blockTimestamp, 16) * 1000 : Date.now();
      C.bus.emit('pad:trade', { chain: 'robinhood', token: c.token, pad: 'pons-v2', t0: c.t0, ts, side: buy ? 'buy' : 'sell', trader: addr(l.topics[2] || l.topics[1]), tokens, quote_native: quote, tx: l.transactionHash });
      s.ponsTrades = (s.ponsTrades || 0) + 1;
    }
  }
  const logRange = (from, to) => ({ fromBlock: '0x' + from.toString(16), toBlock: '0x' + to.toString(16) });
  async function getLogs(from, to, filter) { return rpc('eth_getLogs', [{ fromBlock: '0x' + from.toString(16), toBlock: '0x' + to.toString(16), ...filter }]); }

  async function loop() {
    for (;;) {
      try {
        const head = parseInt(await rpc('eth_blockNumber', []), 16);
        s.head = head;
        if (state.rhLast == null || head - state.rhLast > MAXBACKFILL) {
          if (state.rhLast != null) s.note2 = `gap ${head - state.rhLast} > max backfill; skipped to head-${MAXBACKFILL}`;
          state.rhLast = state.rhLast == null ? head - 3000 : head - MAXBACKFILL;
        }
        s.status = 'up';
        while (state.rhLast < head) {
          const from = state.rhLast + 1, to = Math.min(head, state.rhLast + win);
          let logs;
          try {
            const [a, b] = await rpcBatch([['eth_getLogs', [{ ...logRange(from, to), address: [A.ponsV2, A.airlock, A.pm, A.torch], topics: [[T.ponsLaunched, T.dopplerCreate, T.v4Initialize, T.torchCreated]] }]],
              ['eth_getLogs', [{ ...logRange(from, to), address: A.ponsV1 }]],
              ['eth_getLogs', [{ ...logRange(from, to), topics: [[T.ponsBuy, T.ponsSell]] }]]]).then((r) => { try { ponsTrades(r[2]); } catch (e) { C.srcErr(NAME, e); } return r; });
            logs = [...a, ...b].sort((x, y) => parseInt(x.blockNumber, 16) - parseInt(y.blockNumber, 16) || parseInt(x.logIndex, 16) - parseInt(y.logIndex, 16));
          } catch (e) {
            if (e.circuit) throw e; // host rate-limited: back off (outer catch), don't shrink the window and re-hit it immediately
            if (win > 20) { win = Math.max(20, Math.floor(win / 4)); s.window = win; continue; }
            throw e;
          }
          for (const l of logs) { try { await handle(l); } catch (e) { C.srcErr(NAME, e); } }
          state.rhLast = to; C.saveState(state); s.lastBlock = to; s.lastActivity = C.times().utc;
          win = Math.min(MAXWIN, Math.floor(win * 1.5)); s.window = win; s.lag = head - to;
        }
      } catch (e) { C.srcErr(NAME, e); s.status = e.circuit ? 'rate-limited-backoff' : 'error-retrying'; await C.sleep(e.circuit ? 30000 : 15000); }
      await C.sleep(POLL_MS);
    }
  }
  loop();
};

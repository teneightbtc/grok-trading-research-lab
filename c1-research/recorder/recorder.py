#!/usr/bin/env python3
"""Free public-data recorder (read-only, no keys, no orders).
Venues: Binance USD-M, Bybit linear, OKX swap perps for BTC/ETH/SOL; Deribit options + DVOL.
Output: data/YYYY-MM-DD/<venue>_<channel>.jsonl.gz (UTC day). Each line: recv_ms<TAB>raw-json.
Files are written as gzip members every FLUSH_S seconds (crash-safe up to the last flush)."""
import asyncio, gzip, json, os, shutil, time, signal, logging, datetime as dt
import aiohttp, websockets

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE, 'data')
CFG = dict(FLUSH_S=30, RETENTION_DAYS=60, CAP_GB=40.0, MIN_FREE_GB=15.0, PAUSE_FREE_GB=8.0)
SYMS = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']
OKX = ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'SOL-USDT-SWAP']
HEAVY = {'bookticker', 'bbo', 'depth20', 'book20', 'books5'}
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('rec')

class Store:
    def __init__(self):
        self.buf = {}; self.count = {}; self.last = {}; self.paused = False; self.bytes = {}
    def put(self, venue, ch, raw, now=None):
        if self.paused and ch in HEAVY: return
        now = now or int(time.time() * 1000)
        day = dt.datetime.utcfromtimestamp(now / 1000).strftime('%Y-%m-%d')
        k = (day, f'{venue}_{ch}')
        self.buf.setdefault(k, []).append(f'{now}\t{raw}\n')
        self.count[k[1]] = self.count.get(k[1], 0) + 1; self.last[k[1]] = now
    def flush(self):
        buf, self.buf = self.buf, {}
        for (day, name), lines in buf.items():
            d = os.path.join(DATA, day); os.makedirs(d, exist_ok=True)
            blob = gzip.compress(''.join(lines).encode(), 6)
            with open(os.path.join(d, name + '.jsonl.gz'), 'ab') as f: f.write(blob)
            self.bytes[name] = self.bytes.get(name, 0) + len(blob)
S = Store()

async def ws_loop(name, url, subs=None, ping=None, handler=None, ping_s=20):
    back = 1
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=30, max_size=2**24, open_timeout=20) as ws:
                for s in (subs or []): await ws.send(json.dumps(s))
                log.info('connected %s', name); back = 1
                async def pinger():
                    while True:
                        await asyncio.sleep(ping_s); await ws.send(ping)
                pt = asyncio.create_task(pinger()) if ping else None
                try:
                    async for msg in ws:
                        if msg == 'pong': continue
                        handler(msg)
                finally:
                    if pt: pt.cancel()
        except asyncio.CancelledError: raise
        except Exception as e:
            log.warning('%s disconnected: %r; retry in %ss', name, e, back)
        await asyncio.sleep(back); back = min(back * 2, 60)

# ---------- Binance ----------
_bn_depth = {}
def bn_handler(msg):
    m = json.loads(msg); st = m.get('stream', ''); d = m.get('data', {})
    if st.endswith('@aggTrade'): S.put('binance', 'aggtrade', json.dumps(d, separators=(',', ':')))
    elif st.endswith('@bookTicker'): S.put('binance', 'bookticker', json.dumps(d, separators=(',', ':')))
    elif '@depth20' in st: _bn_depth[d.get('s')] = d     # sampled each second
    elif st.endswith('@markPrice@1s'): S.put('binance', 'mark', json.dumps(d, separators=(',', ':')))
    elif st == '!forceOrder@arr': S.put('binance', 'liq', json.dumps(d, separators=(',', ':')))
def bn_url(kind):
    # Binance split USD-M streams: high-frequency book streams on /public, the rest on /market
    if kind == 'public': ss = [f'{s.lower()}@{c}' for s in SYMS for c in ('bookTicker', 'depth20@500ms')]
    else: ss = [f'{s.lower()}@{c}' for s in SYMS for c in ('aggTrade', 'markPrice@1s')] + ['!forceOrder@arr']
    return f'wss://fstream.binance.com/{kind}/stream?streams=' + '/'.join(ss)

# ---------- Bybit ----------
_bb_book = {}
def bb_handler(msg):
    m = json.loads(msg); t = m.get('topic', '')
    if not t: return
    if t.startswith('orderbook.50.'):
        sym = t.split('.')[-1]; d = m['data']
        if m.get('type') == 'snapshot': _bb_book[sym] = {'b': {p: q for p, q in d['b']}, 'a': {p: q for p, q in d['a']}, 'u': d.get('u'), 'ts': m.get('ts')}
        elif sym in _bb_book:
            bk = _bb_book[sym]
            for side in ('b', 'a'):
                for p, q in d.get(side, []):
                    if float(q) == 0: bk[side].pop(p, None)
                    else: bk[side][p] = q
            bk['u'] = d.get('u'); bk['ts'] = m.get('ts')
        return
    ch = {'publicTrade': 'trade', 'orderbook.1': 'bbo', 'tickers': 'ticker', 'allLiquidation': 'liq'}
    for pre, c in ch.items():
        if t.startswith(pre + '.'): S.put('bybit', c, msg); return
BB_SUBS = [{'op': 'subscribe', 'args': [f'{c}.{s}' for c in ('publicTrade', 'orderbook.1', 'orderbook.50', 'tickers', 'allLiquidation') for s in SYMS]}]

# ---------- OKX ----------
_okx_books = {}
def okx_handler(msg):
    if msg == 'pong': return
    m = json.loads(msg); a = m.get('arg', {}); c = a.get('channel')
    if 'data' not in m: return
    if c == 'books5': _okx_books[a.get('instId')] = m; return
    mp = {'trades': 'trade', 'liquidation-orders': 'liq', 'funding-rate': 'funding', 'mark-price': 'mark', 'open-interest': 'oi'}
    if c in mp: S.put('okx', mp[c], msg)
OKX_SUBS = [{'op': 'subscribe', 'args': [{'channel': c, 'instId': i} for c in ('trades', 'books5', 'funding-rate', 'mark-price', 'open-interest') for i in OKX] + [{'channel': 'liquidation-orders', 'instType': 'SWAP'}]}]

async def sampler():
    """Write 1-second top-of-book depth snapshots (top 20 Binance/Bybit, top 5 OKX)."""
    while True:
        await asyncio.sleep(1.0); now = int(time.time() * 1000)
        for s, d in list(_bn_depth.items()):
            S.put('binance', 'depth20', json.dumps({'s': s, 'E': d.get('E'), 'T': d.get('T'), 'b': d.get('b'), 'a': d.get('a')}, separators=(',', ':')), now)
        for s, bk in list(_bb_book.items()):
            b = sorted(bk['b'].items(), key=lambda x: -float(x[0]))[:20]; a = sorted(bk['a'].items(), key=lambda x: float(x[0]))[:20]
            S.put('bybit', 'book20', json.dumps({'s': s, 'ts': bk['ts'], 'u': bk['u'], 'b': b, 'a': a}, separators=(',', ':')), now)
        for i, m in list(_okx_books.items()):
            S.put('okx', 'books5', json.dumps(m, separators=(',', ':')), now)

# ---------- REST pollers ----------
async def get(sess, url, params=None):
    async with sess.get(url, params=params, timeout=aiohttp.ClientTimeout(total=30)) as r:
        r.raise_for_status(); return await r.text()
async def poll(name, every, fn):
    async with aiohttp.ClientSession() as sess:
        while True:
            t0 = time.time()
            try: await fn(sess)
            except asyncio.CancelledError: raise
            except Exception as e: log.warning('poll %s: %r', name, e)
            await asyncio.sleep(max(1, every - (time.time() - t0)))
async def bn_oi(sess):
    for s in SYMS:
        S.put('binance', 'oi', await get(sess, 'https://fapi.binance.com/fapi/v1/openInterest', {'symbol': s}))
async def deribit_opts(sess):
    for c in ('BTC', 'ETH'):
        S.put('deribit', 'options', await get(sess, 'https://www.deribit.com/api/v2/public/get_book_summary_by_currency', {'currency': c, 'kind': 'option'}))
    S.put('deribit', 'options_usdc', await get(sess, 'https://www.deribit.com/api/v2/public/get_book_summary_by_currency', {'currency': 'USDC', 'kind': 'option'}))
async def deribit_dvol(sess):
    end = int(time.time() * 1000)
    for c in ('BTC', 'ETH'):
        S.put('deribit', 'dvol', await get(sess, 'https://www.deribit.com/api/v2/public/get_volatility_index_data', {'currency': c, 'start_timestamp': end - 600000, 'end_timestamp': end, 'resolution': '60'}))

# ---------- housekeeping ----------
def du(path):
    tot = 0
    for r, _, fs in os.walk(path):
        for f in fs:
            try: tot += os.path.getsize(os.path.join(r, f))
            except OSError: pass
    return tot
def housekeeping():
    os.makedirs(DATA, exist_ok=True)
    days = sorted(d for d in os.listdir(DATA) if len(d) == 10)
    cutoff = (dt.datetime.utcnow() - dt.timedelta(days=CFG['RETENTION_DAYS'])).strftime('%Y-%m-%d')
    today = dt.datetime.utcnow().strftime('%Y-%m-%d')
    for d in days:
        if d < cutoff: shutil.rmtree(os.path.join(DATA, d), ignore_errors=True); log.info('retention: removed %s', d)
    days = sorted(d for d in os.listdir(DATA) if len(d) == 10)
    while days and days[0] != today and (du(DATA) / 1e9 > CFG['CAP_GB'] or shutil.disk_usage(DATA).free / 1e9 < CFG['MIN_FREE_GB']):
        shutil.rmtree(os.path.join(DATA, days.pop(0)), ignore_errors=True); log.info('cap/free-space: removed oldest day')
    free = shutil.disk_usage(DATA).free / 1e9
    S.paused = free < CFG['PAUSE_FREE_GB']
    return free

def write_heartbeat(free):
    now = int(time.time() * 1000)
    hb = {'ts': now, 'utc': dt.datetime.utcnow().isoformat(timespec='seconds') + 'Z', 'free_gb': round(free, 1), 'paused_heavy': S.paused,
          'data_gb': None, 'channels': {k: {'msgs': S.count[k], 'age_s': round((now - S.last.get(k, now)) / 1000), 'gz_mb_this_run': round(S.bytes.get(k, 0) / 1e6, 1)} for k in sorted(S.count)}}
    tmp = os.path.join(BASE, 'heartbeat.json.tmp'); open(tmp, 'w').write(json.dumps(hb, indent=1)); os.replace(tmp, os.path.join(BASE, 'heartbeat.json'))

async def flusher():
    n = 0
    # Write immediately so a just-started process is not mistaken for frozen
    # (heartbeat used to appear only after the first 30s flush sleep).
    try:
        write_heartbeat(shutil.disk_usage(DATA).free / 1e9)
    except Exception as e:
        log.error('heartbeat failed: %r', e)
    while True:
        await asyncio.sleep(CFG['FLUSH_S'])
        try: S.flush()
        except Exception as e: log.error('flush failed: %r', e)
        n += 1
        if n % 20 == 1:
            try: free = housekeeping()
            except Exception as e: free = -1; log.error('housekeeping: %r', e)
        else: free = shutil.disk_usage(DATA).free / 1e9
        try: write_heartbeat(free)
        except Exception as e: log.error('heartbeat failed: %r', e)

async def main():
    housekeeping()
    tasks = [
        ws_loop('binance_public', bn_url('public'), handler=bn_handler),
        ws_loop('binance_market', bn_url('market'), handler=bn_handler),
        ws_loop('bybit', 'wss://stream.bybit.com/v5/public/linear', BB_SUBS, json.dumps({'op': 'ping'}), bb_handler),
        ws_loop('okx', 'wss://ws.okx.com/ws/v5/public', OKX_SUBS, 'ping', okx_handler, 20),
        sampler(), flusher(),
        poll('binance_oi', 60, bn_oi), poll('deribit_options', 300, deribit_opts), poll('deribit_dvol', 60, deribit_dvol),
    ]
    await asyncio.gather(*tasks)

if __name__ == '__main__':
    loop = asyncio.new_event_loop()
    def stop(*_):
        try: S.flush()
        finally: os._exit(0)
    signal.signal(signal.SIGTERM, stop); signal.signal(signal.SIGINT, stop)
    loop.run_until_complete(main())

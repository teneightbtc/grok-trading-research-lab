#!/usr/bin/env python3
"""C1 ETH volume-spike momentum PAPER-TRADING bot. Public market data only; no keys, no orders, no money.
Data: Binance USD-M public REST klines + kline_5m websocket (fallback: Bybit public REST, then OKX public REST).
2026-11-05: OKX ETH-USDT-SWAP added because the box is geo-blocked by Binance fapi (451) and Bybit (403)."""
import os, sys, json, time, math, sqlite3, threading, queue, logging, signal as _signal, datetime as dt
from logging.handlers import RotatingFileHandler
import requests
import core
from core import P, Engine, Book, FIVE_MIN

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('C1_DB', os.path.join(HERE, 'c1_paper.db'))
HB = os.path.join(HERE, 'heartbeat.json')
PIDF = os.path.join(HERE, 'bot.pid')
PRIMARY = 'maker_1000'
BOOKS = [('maker_1000', 1000.0, 'maker'), ('maker_2000', 2000.0, 'maker'), ('taker_1000', 1000.0, 'taker')]
DUBAI = dt.timezone(dt.timedelta(hours=4))
UA = {'User-Agent': 'c1-paper-bot/1.0'}

log = logging.getLogger('c1')
def setup_logging():
    ld = os.environ.get('C1_LOGDIR', os.path.join(HERE, 'logs')); os.makedirs(ld, exist_ok=True)
    h = RotatingFileHandler(os.path.join(ld, 'bot.log'), maxBytes=5_000_000, backupCount=5)
    h.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
    log.addHandler(h); log.setLevel(logging.INFO)
    if sys.stdout.isatty():
        sh = logging.StreamHandler(sys.stdout); sh.setFormatter(h.formatter); log.addHandler(sh)

def iso(t_ms, tz=dt.timezone.utc):
    return dt.datetime.fromtimestamp(t_ms / 1000, tz).strftime('%Y-%m-%d %H:%M')

# ------------------------------------------------------------------ store
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1), last_t INTEGER, json TEXT, updated TEXT);
CREATE TABLE IF NOT EXISTS bars(t INTEGER PRIMARY KEY, t_utc TEXT, o REAL, h REAL, l REAL, c REAL, v REAL, qv REAL,
  base_med_qv REAL, relv15 REAL, ret15 REAL, atrh REAL, source TEXT, replayed INTEGER, processed_at TEXT);
CREATE TABLE IF NOT EXISTS signals(id INTEGER PRIMARY KEY, bar_t INTEGER, t_utc TEXT, t_dubai TEXT, dir INTEGER,
  ret15 REAL, relv15 REAL, base_med_qv REAL, close REAL, atrh REAL, new_cluster INTEGER, action_primary TEXT,
  actions TEXT, replayed INTEGER);
CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, signal_id INTEGER, book TEXT, virtual INTEGER,
  kind TEXT, status TEXT, limit_px REAL, fill_px REAL, touched INTEGER, traded_through INTEGER, notional REAL,
  entry_bar_t INTEGER, resolved_at_t INTEGER, note TEXT, book_bid REAL, book_ask REAL);
CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY AUTOINCREMENT, book TEXT, virtual INTEGER, signal_id INTEGER,
  dir INTEGER, entry_liq TEXT, entry_t INTEGER, entry_utc TEXT, entry_dubai TEXT, entry_px REAL, qty REAL, notional REAL,
  lev REAL, size_mult REAL, exit_t INTEGER, exit_utc TEXT, exit_dubai TEXT, exit_px REAL, exit_reason TEXT, gross REAL,
  fees REAL, funding REAL, net REAL, net_bp REAL, equity_after REAL, mae REAL, legs TEXT);
CREATE TABLE IF NOT EXISTS funding(id INTEGER PRIMARY KEY AUTOINCREMENT, t INTEGER, t_utc TEXT, book TEXT, virtual INTEGER,
  signal_id INTEGER, rate REAL, mark REAL, amount REAL);
CREATE TABLE IF NOT EXISTS equity(t INTEGER, book TEXT, equity REAL, equity_mtm REAL, peak REAL, in_pos INTEGER,
  PRIMARY KEY(t, book));
CREATE TABLE IF NOT EXISTS daily(day TEXT, book TEXT, start_eq REAL, end_eq REAL, pnl REAL, halted TEXT,
  PRIMARY KEY(day, book));
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, kind TEXT, msg TEXT);
"""

class Store:
    def __init__(self, path=DB):
        self.c = sqlite3.connect(path, timeout=30, isolation_level=None)
        self.c.execute('PRAGMA journal_mode=WAL'); self.c.execute('PRAGMA synchronous=NORMAL')
        self.c.executescript(SCHEMA)
        cols = [r[1] for r in self.c.execute('PRAGMA table_info(orders)')]
        for col, ty in (('note', 'TEXT'), ('book_bid', 'REAL'), ('book_ask', 'REAL')):
            if col not in cols: self.c.execute(f'ALTER TABLE orders ADD COLUMN {col} {ty}')
    def meta(self, k, v=None):
        if v is None:
            r = self.c.execute('SELECT value FROM meta WHERE key=?', (k,)).fetchone(); return r[0] if r else None
        self.c.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (k, str(v)))
    def event(self, kind, msg):
        self.c.execute('INSERT INTO events(ts,kind,msg) VALUES(?,?,?)', (dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'), kind, msg))
    def load(self):
        r = self.c.execute('SELECT last_t, json FROM state WHERE id=1').fetchone()
        return (r[0], json.loads(r[1])) if r else (None, None)
    def next_sig_id(self):
        r = self.c.execute('SELECT COALESCE(MAX(id),0)+1 FROM signals').fetchone(); return r[0]

# ------------------------------------------------------------------ data feeds
class Binance:
    name = 'binance-usdm'
    REST = 'https://fapi.binance.com'
    WS = 'wss://fstream.binance.com/market/ws/ethusdt@kline_5m'   # 2026 routed endpoint (legacy /ws/ path times out)
    def __init__(self): self.s = requests.Session(); self.s.headers.update(UA)
    def get(self, path, **params):
        for i in range(5):
            try:
                r = self.s.get(self.REST + path, params=params, timeout=15)
                if r.status_code in (451, 403): raise PermissionError(f'geo-blocked {r.status_code}')
                r.raise_for_status(); return r.json()
            except PermissionError: raise
            except Exception as e:
                log.warning('REST %s failed (%s), retry %d', path, e, i + 1); time.sleep(2 * (i + 1))
        raise RuntimeError('REST failed ' + path)
    def klines(self, start=None, limit=1500):
        p = dict(symbol=P['SYMBOL'], interval='5m', limit=limit)
        if start is not None: p['startTime'] = start
        out = []
        for k in self.get('/fapi/v1/klines', **p):
            out.append((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), int(k[6])))
        return out
    def funding(self, T):
        """Funding events whose time floors to the 5m bar starting at T. Returns (rate, mark) or None."""
        rows = self.get('/fapi/v1/fundingRate', symbol=P['SYMBOL'], startTime=T, endTime=T + FIVE_MIN - 1, limit=10)
        if not rows: return None
        rate = sum(float(x['fundingRate']) for x in rows)
        mark = float(rows[-1].get('markPrice') or 0) or None
        return rate, mark
    def next_funding_time(self):
        try: return int(self.get('/fapi/v1/premiumIndex', symbol=P['SYMBOL'])['nextFundingTime'])
        except Exception: return None

class Bybit(Binance):
    name = 'bybit-linear'
    REST = 'https://api.bybit.com'
    WS = None
    def klines(self, start=None, limit=1000):
        p = dict(category='linear', symbol=P['SYMBOL'], interval='5', limit=min(limit, 1000))
        if start is not None: p['start'] = start
        rows = self.get('/v5/market/kline', **p)['result']['list']
        return sorted((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), int(k[0]) + FIVE_MIN - 1) for k in rows)
    def funding(self, T):
        rows = self.get('/v5/market/funding/history', category='linear', symbol=P['SYMBOL'], startTime=T, endTime=T + FIVE_MIN - 1)['result']['list']
        if not rows: return None
        return sum(float(x['fundingRate']) for x in rows), None
    def next_funding_time(self):
        try: return int(self.get('/v5/market/tickers', category='linear', symbol=P['SYMBOL'])['result']['list'][0]['nextFundingTime'])
        except Exception: return None

class OKX(Binance):
    """OKX public REST, ETH-USDT-SWAP perp (REST polling, no websocket).
    Volume: OKX candles give vol (contracts, ctVal 0.1 ETH), volCcy (ETH) and volCcyQuote (USDT). We use volCcy (ETH),
    i.e. the same base-asset unit as Binance kline field 5, so core.Bars' qv = v * close is a USDT notional exactly as
    before. The C1 signal is relative (15m qv / (3 x median 5m qv over the previous 24h) > 12x), so the unit cancels as long
    as the whole rolling history comes from one exchange - which it does: Bars is rebuilt from the active feed on every start.
    OKX returns candles newest-first and includes the still-forming bar (confirm='0'); only confirm='1' bars are used."""
    name = 'okx-swap'
    REST = 'https://www.okx.com'
    WS = None
    INST = 'ETH-USDT-SWAP'
    def get(self, path, **params):
        for i in range(5):
            try:
                r = self.s.get(self.REST + path, params=params, timeout=15)
                if r.status_code in (451, 403): raise PermissionError(f'geo-blocked {r.status_code}')
                if r.status_code == 429: raise RuntimeError('rate limited 429')
                r.raise_for_status(); j = r.json()
                if str(j.get('code')) != '0': raise RuntimeError(f"okx code {j.get('code')} {j.get('msg')}")
                return j['data']
            except PermissionError: raise
            except Exception as e:
                log.warning('REST %s failed (%s), retry %d', path, e, i + 1); time.sleep(2 * (i + 1))
        raise RuntimeError('REST failed ' + path)
    @staticmethod
    def _row(k):
        t = int(k[0]); return (t, float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[6]), t + FIVE_MIN - 1)
    def klines(self, start=None, limit=300):
        """Closed 5m bars (confirm=1), oldest-first. start=None -> latest `limit` closed bars; else all closed bars with
        open time >= start, paginating backwards with the `after` cursor (history-candles, newest-first, <=300/page)."""
        if start is None:
            rows = self.get('/api/v5/market/candles', instId=self.INST, bar='5m', limit=min(limit + 1, 300))
            out = sorted(self._row(k) for k in rows if k[8] == '1')
            return out[-limit:]
        out = {}; after = None
        for _ in range(200):
            p = dict(instId=self.INST, bar='5m', limit=300)
            if after is not None: p['after'] = after
            rows = self.get('/api/v5/market/history-candles', **p)
            if not rows: break
            for k in rows:
                if k[8] == '1' and int(k[0]) >= start: out[int(k[0])] = self._row(k)
            oldest = min(int(k[0]) for k in rows)
            if oldest <= start or (after is not None and oldest >= after): break
            after = oldest; time.sleep(0.15)                      # history-candles limit: 20 req / 2 s
        return [out[t] for t in sorted(out)]
    def funding(self, T):
        """Settled funding whose time floors to the 5m bar starting at T. Uses realizedRate (actual settled rate)."""
        rows = self.get('/api/v5/public/funding-rate-history', instId=self.INST, before=T - 1, after=T + FIVE_MIN, limit=10)
        rows = [x for x in rows if T <= int(x['fundingTime']) < T + FIVE_MIN]
        if not rows: return None
        return sum(float(x.get('realizedRate') or x['fundingRate']) for x in rows), None   # no mark in OKX history -> bar open
    def next_funding_time(self):
        try: return int(self.get('/api/v5/public/funding-rate', instId=self.INST)[0]['fundingTime'])
        except Exception: return None
    def ticker(self):
        """(bid, ask, last) from the public REST ticker; used for the post-only check and heartbeat last_px."""
        x = self.get('/api/v5/market/ticker', instId=self.INST)[0]
        return float(x['bidPx']), float(x['askPx']), float(x['last'])

class BookThread(threading.Thread):
    """Best bid/ask from the public bookTicker stream (used only to model post-only rejection)."""
    URL = 'wss://fstream.binance.com/public/ws/ethusdt@bookTicker'
    def __init__(self, status):
        super().__init__(daemon=True); self.status = status
    def run(self):
        import websocket
        while True:
            try:
                def on_msg(ws, m):
                    x = json.loads(m)
                    if 'b' in x: self.status['book'] = (float(x['b']), float(x['a']), time.time())
                ws = websocket.WebSocketApp(self.URL, on_message=on_msg); self.ws = ws
                ws.run_forever(ping_interval=60, ping_timeout=20)
            except Exception as e:
                log.warning('bookTicker ws error %s', e)
            time.sleep(5)

class WSThread(threading.Thread):
    def __init__(self, url, q, status):
        super().__init__(daemon=True); self.url = url; self.q = q; self.status = status
    def run(self):
        import websocket
        while True:
            try:
                def on_msg(ws, m):
                    k = json.loads(m).get('k')
                    if not k: return
                    self.status['last_msg'] = time.time(); self.status['last_px'] = float(k['c'])
                    if k.get('x'):
                        bk = self.status.get('book')
                        self.status['book_at_close'] = (bk[0], bk[1]) if bk and time.time() - bk[2] < 5 else None
                        self.q.put((int(k['t']), float(k['o']), float(k['h']), float(k['l']), float(k['c']), float(k['v']), int(k['T'])))
                def on_open(ws): self.status['connected'] = True; self.status['connects'] = self.status.get('connects', 0) + 1; log.info('websocket connected')
                ws = websocket.WebSocketApp(self.url, on_message=on_msg, on_open=on_open)
                self.ws = ws; self.status['last_msg'] = time.time()
                ws.run_forever(ping_interval=60, ping_timeout=20)
            except Exception as e:
                log.warning('websocket error %s', e)
            self.status['connected'] = False
            time.sleep(5)

# ------------------------------------------------------------------ bot
class Bot:
    def __init__(self):
        self.st = Store()
        self.feed = None; self.engine = None; self.last_t = None
        self.q = queue.Queue(); self.ws_status = {'connected': False}
        self.fund_cache = {}; self.next_fund = None
        self.stop = False

    def pick_feed(self):
        # Always prefer Binance (the feed C1 was validated on), then Bybit, then OKX. C1_SOURCE=<name> forces one first.
        # (Previously the stored meta 'source' reordered this; dropped so the bot returns to Binance when reachable.)
        order = [Binance, Bybit, OKX]
        forced = os.environ.get('C1_SOURCE')
        if forced: order = [F for F in order if F.name == forced] + [F for F in order if F.name != forced]
        for F in order:
            f = F()
            try:
                k = f.klines(limit=2)
                if k: log.info('data source: %s', f.name); return f
            except Exception as e:
                log.warning('source %s unavailable: %s', F.name, e)
        raise RuntimeError('no data source reachable')

    def funding_fn(self, T):
        if T in self.fund_cache: return self.fund_cache[T]
        if (T // 1000) % 3600 != 0: return None          # funding settles on the hour
        res = None
        for i in range(4):
            try: res = self.feed.funding(T)
            except Exception as e: log.warning('funding fetch failed %s', e)
            # retry if this was the scheduled funding time but the record is not published yet
            if res or not (self.next_fund and abs(self.next_fund - T) < 60_000) or time.time() * 1000 > T + 3_600_000: break
            time.sleep(5)
        if res:
            rate, mark = res
            if not mark: mark = self.engine.bars.o[-1] if self.engine.bars.t and self.engine.bars.t[-1] == T else self.engine.bars.c[-1]
            res = (rate, mark)
        self.fund_cache[T] = res
        return res

    def closed_klines_since(self, start):
        """All closed klines with open time >= start (paginated)."""
        out = []; now = int(time.time() * 1000)
        while True:
            ks = self.feed.klines(start=start, limit=1500 if isinstance(self.feed, Binance) and not isinstance(self.feed, Bybit) else 1000)
            ks = [k for k in ks if k[6] < now and k[0] >= start]
            if not ks: break
            out += ks
            if len(ks) < 900: break
            start = ks[-1][0] + FIVE_MIN
        dd = {}
        for k in out: dd[k[0]] = k
        return [dd[t] for t in sorted(dd)]

    def init(self):
        self.feed = self.pick_feed()
        prev = self.st.meta('source')
        if prev and prev != self.feed.name:
            msg = f'data source changed {prev} -> {self.feed.name}; rolling history (baseline/ATR) rebuilt entirely from {self.feed.name}'
            log.warning(msg); self.st.event('feed_switch', msg)
        self.st.meta('source', self.feed.name)
        if not self.st.meta('started_at'):
            self.st.meta('started_at', int(time.time() * 1000))
            self.st.meta('params', json.dumps(P)); self.st.meta('primary_book', PRIMARY)
            self.st.event('start', 'first start; params ' + json.dumps(P))
        last_t, state = self.st.load()
        self.engine = Engine({n: Book(n, eq, kind) for n, eq, kind in BOOKS})
        # warm-up history: 1100 bars before the first bar to process
        now = int(time.time() * 1000)
        if last_t is None:
            hist = self.closed_klines_since(now - 1150 * FIVE_MIN)
            for k in hist: self.engine.bars.append(*k[:6])
            self.last_t = self.engine.bars.last_t
            log.info('fresh start: warmed up with %d bars, live processing from %s UTC', len(hist), iso(self.last_t + FIVE_MIN))
            self.st.event('warmup', f'{len(hist)} bars, first live bar {iso(self.last_t + FIVE_MIN)} UTC')
            ind = self.engine.bars.indicators()
            log.info('baseline now: median 5m quote vol %.0f USDT, 15m relv %.2f, atrh %.2f', ind['base'], ind['relv'], ind['atrh'])
            self.save_state(None, None, None, [], replayed=0)
        else:
            self.engine.load_state(state); self.last_t = last_t
            hist = self.closed_klines_since(last_t - 1150 * FIVE_MIN)
            pre = [k for k in hist if k[0] <= last_t]; post = [k for k in hist if k[0] > last_t]
            for k in pre: self.engine.bars.append(*k[:6])
            msg = f'restart: state restored at bar {iso(last_t)} UTC; replaying {len(post)} missed closed bars'
            log.info(msg); self.st.event('restart', msg)
            for k in post: self.process(k, replayed=1)
        self.next_fund = self.feed.next_funding_time()

    def save_state(self, k, ind, sig, events, replayed):
        c = self.st.c; e = self.engine
        c.execute('BEGIN')
        try:
            if k is not None:
                t = k[0]
                c.execute('INSERT OR REPLACE INTO bars VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                          (t, iso(t), k[1], k[2], k[3], k[4], k[5], k[5] * k[4], ind and ind['base'], ind and ind['relv'],
                           ind and ind['r'], ind and ind['atrh'], self.feed.name, replayed, dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')))
                if sig:
                    c.execute('INSERT INTO signals VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                              (sig['id'], sig['t'], iso(sig['t'] + FIVE_MIN), iso(sig['t'] + FIVE_MIN, DUBAI), sig['d'], sig['r'], sig['relv'],
                               sig['base'], sig['close'], sig['atrh'], int(sig['new_cluster']), sig['actions'].get(PRIMARY),
                               json.dumps(sig['actions']), replayed))
                    for bname, a in sig['actions'].items():
                        b = e.books[bname]
                        if a.startswith('order_placed'):
                            bk = sig.get('book') or (None, None)
                            c.execute('INSERT INTO orders(signal_id,book,virtual,kind,status,limit_px,notional,entry_bar_t,book_bid,book_ask) VALUES(?,?,?,?,?,?,?,?,?,?)',
                                      (sig['id'], bname, 0, b.kind, 'pending', sig['close'] if b.kind == 'maker' else None, b.pending['notional'], t + FIVE_MIN, bk[0], bk[1]))
                        else:
                            c.execute('INSERT INTO orders(signal_id,book,virtual,kind,status,entry_bar_t) VALUES(?,?,?,?,?,?)', (sig['id'], bname, 0, b.kind, a, t + FIVE_MIN))
                    for v in e.virtual:
                        if v.pending and v.pending['sig_id'] == sig['id']:
                            c.execute('INSERT INTO orders(signal_id,book,virtual,kind,status,limit_px,notional,entry_bar_t) VALUES(?,?,?,?,?,?,?,?)',
                                      (sig['id'], v.name, 1, v.kind, 'pending', sig['close'] if v.kind == 'maker' else None, v.pending['notional'], t + FIVE_MIN))
                for ev in events:
                    vb = int(ev.get('virtual', False))
                    if ev['type'] in ('fill', 'missed'):
                        c.execute('UPDATE orders SET status=?, fill_px=?, touched=?, traded_through=?, resolved_at_t=?, note=? WHERE signal_id=? AND book=? AND status="pending"',
                                  ('filled' if ev['type'] == 'fill' else 'missed', ev['px'] if ev['type'] == 'fill' else None,
                                   int(ev['touch']), int(ev['through']), t, ev.get('note'), ev['sig_id'], ev['book']))
                    elif ev['type'] == 'funding':
                        c.execute('INSERT INTO funding(t,t_utc,book,virtual,signal_id,rate,mark,amount) VALUES(?,?,?,?,?,?,?,?)',
                                  (ev['T'], iso(ev['T']), ev['book'], vb, None, ev['rate'], ev['mark'], ev['amount']))
                    elif ev['type'] == 'close':
                        c.execute('INSERT INTO trades(book,virtual,signal_id,dir,entry_liq,entry_t,entry_utc,entry_dubai,entry_px,qty,notional,lev,size_mult,exit_t,exit_utc,exit_dubai,exit_px,exit_reason,gross,fees,funding,net,net_bp,equity_after,mae,legs) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                                  (ev['book'], vb, ev['sig_id'], ev['d'], ev['entry_liq'], ev['entry_t'], iso(ev['entry_t']), iso(ev['entry_t'], DUBAI),
                                   ev['entry_px'], ev['qty'], ev['notional'], ev['lev'], ev['mult'], ev['exit_t'], iso(ev['exit_t'] + FIVE_MIN),
                                   iso(ev['exit_t'] + FIVE_MIN, DUBAI), ev['exit_px'], ev['reason'], ev['gross'], ev['fees'], ev['funding'],
                                   ev['net'], ev['net_bp'], ev.get('equity_after'), ev['mae'], json.dumps(ev['legs'])))
                for n, b in e.books.items():
                    c.execute('INSERT OR REPLACE INTO equity VALUES(?,?,?,?,?,?)', (t, n, b.equity, b.mtm(k[4]), b.peak, int(b.pos is not None)))
                    c.execute('INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?)', (b.day, n, b.day_start, b.equity, b.equity - b.day_start,
                              'KILL_SWITCH' if b.killed else b.day_halt))
                    if b.killed and not self.st.meta(f'killed_{n}'):
                        self.st.meta(f'killed_{n}', t); self.st.event('kill_switch', f'{n} hit -{P["DD_STOP"]*100:.0f}% from peak; trading stopped')
            st = e.state()
            lt = k[0] if k is not None else self.last_t
            c.execute('INSERT OR REPLACE INTO state VALUES(1,?,?,?)', (lt, json.dumps(st), dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')))
            c.execute('COMMIT')
        except Exception:
            c.execute('ROLLBACK'); raise

    def process(self, k, replayed=0, book_snap=None):
        t = k[0]
        if t <= self.last_t: return
        sid = self.st.next_sig_id()
        if book_snap is None and not replayed and time.time() * 1000 - (t + FIVE_MIN) < 20_000:
            bk = self.ws_status.get('book')          # REST path, still within 20s of the close
            if bk and time.time() - bk[2] < 5: book_snap = (bk[0], bk[1])
            elif hasattr(self.feed, 'ticker'):       # REST-only feed (OKX): live best bid/ask right after the close
                try:
                    bid, ask, last = self.feed.ticker(); book_snap = (bid, ask)
                    self.ws_status['book'] = (bid, ask, time.time()); self.ws_status['last_px'] = last
                except Exception as e: log.warning('ticker fetch failed %s', e)
        ind, events, sig = self.engine.on_bar(t, *k[1:6], funding_fn=self.funding_fn, primary=PRIMARY, next_sig_id=sid, book_snap=book_snap)
        if sig: sig['id'] = sid
        self.save_state(k, ind, sig, events, replayed)
        self.last_t = t
        if sig:
            log.info('SIGNAL #%d %s dir=%+d ret15=%.3f%% relv15=%.1fx book=%s post_only_reject=%s actions=%s%s', sid, iso(t + FIVE_MIN), sig['d'], sig['r'] * 100, sig['relv'],
                     sig.get('book'), sig.get('po_reject'), sig['actions'], ' (replayed)' if replayed else '')
        for ev in events:
            if ev['type'] != 'exit_leg' and not ev.get('virtual'):
                log.info('EVENT %s', {kk: (round(vv, 6) if isinstance(vv, float) else vv) for kk, vv in ev.items() if kk != 'legs'})
        if ind and (t // FIVE_MIN) % 12 == 0:
            log.info('bar %s UTC c=%.2f base(med 5m qv)=%.0f relv15=%.2f ret15=%.3f%% atrh=%.2f eq=%s', iso(t), k[4], ind['base'], ind['relv'],
                     ind['r'] * 100, ind['atrh'], {n: round(b.mtm(k[4]), 2) for n, b in self.engine.books.items()})

    def heartbeat(self):
        b = self.engine.bars
        hb = dict(pid=os.getpid(), ts=time.time(), ts_utc=dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'),
                  source=self.feed.name, ws_connected=self.ws_status.get('connected'), ws_last_msg=self.ws_status.get('last_msg'),
                  ws_connects=self.ws_status.get('connects', 0), last_px=self.ws_status.get('last_px'),
                  book=self.ws_status.get('book'),
                  last_closed_bar_utc=iso(self.last_t) if self.last_t else None)
        tmp = HB + '.tmp'
        with open(tmp, 'w') as f: json.dump(hb, f)
        os.replace(tmp, HB)

    def catch_up(self):
        ks = self.closed_klines_since(self.last_t + FIVE_MIN)
        for k in ks: self.process(k)
        return len(ks)

    def run(self):
        self.init()
        if self.feed.WS:
            self.wst = WSThread(self.feed.WS, self.q, self.ws_status); self.wst.start()
            BookThread(self.ws_status).start()
        self.heartbeat(); last_hb = 0; last_nf = time.time(); last_probe = time.time(); probe_ok = 0
        # REST-only feeds poll: next bar is due 3s after its close (ws feeds: 20s grace for the websocket first)
        grace = 20_000 if self.feed.WS else 3_000
        while not self.stop:
            try:
                k = self.q.get(timeout=5)
                if k[0] == self.last_t + FIVE_MIN: self.process(k, book_snap=self.ws_status.get('book_at_close'))
                elif k[0] > self.last_t: log.info('ws bar out of sequence, REST catch-up'); self.catch_up()
            except queue.Empty:
                pass
            now = time.time() * 1000
            # REST fallback: next bar closed >20s ago but not processed (ws down / lagging)
            if now > self.last_t + 2 * FIVE_MIN + grace:
                n = self.catch_up()
                if n: log.info('REST catch-up processed %d bar(s) (ws connected=%s)', n, self.ws_status.get('connected'))
            if time.time() - last_hb > 15:
                if hasattr(self.feed, 'ticker'):
                    try:
                        bid, ask, last = self.feed.ticker()
                        self.ws_status['book'] = (bid, ask, time.time()); self.ws_status['last_px'] = last
                    except Exception as e: log.warning('ticker fetch failed %s', e)
                self.heartbeat(); last_hb = time.time()
            # on a fallback feed: probe Binance every 30 min; after 2 consecutive successes exit cleanly so the supervisor
            # restarts us and the whole rolling history is rebuilt from Binance (never mixes exchanges within one run)
            if type(self.feed) is not Binance:
                if time.time() - last_probe > 1800 and not os.environ.get('C1_SOURCE'):
                    last_probe = time.time()
                    try: probe_ok = probe_ok + 1 if Binance().klines(limit=2) else 0
                    except Exception: probe_ok = 0
                    if probe_ok >= 2:
                        msg = f'Binance reachable again; exiting to restart on Binance (current feed {self.feed.name})'
                        log.info(msg); self.st.event('feed_switch', msg); return
            # websocket stall guard: no message for 90s -> force reconnect
            wst = getattr(self, 'wst', None)
            if wst and getattr(wst, 'ws', None) and time.time() - (self.ws_status.get('last_msg') or 0) > 90:
                log.warning('websocket silent >90s, forcing reconnect'); self.ws_status['last_msg'] = time.time()
                try: wst.ws.close()
                except Exception: pass
            if time.time() - last_nf > 1800: self.next_fund = self.feed.next_funding_time() or self.next_fund; last_nf = time.time()

def main():
    setup_logging()
    with open(PIDF, 'w') as f: f.write(str(os.getpid()))
    bot = Bot()
    def _term(*a): log.info('SIGTERM received, exiting'); sys.exit(0)
    _signal.signal(_signal.SIGTERM, _term)
    log.info('C1 paper bot starting (pid %d) PAPER ONLY - no orders are sent anywhere', os.getpid())
    bot.run()

if __name__ == '__main__':
    main()

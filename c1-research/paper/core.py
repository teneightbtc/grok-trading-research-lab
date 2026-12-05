"""C1 paper-trading core: pure, I/O-free simulation logic.
Mirrors $PROJECT_ROOT/r2 (eng.py sim(), sig.volspike(), stage3.trades(maker_entry=True)) bar for bar on 5m bars.
PAPER ONLY - no exchange connectivity here."""
import math, json, statistics
from collections import deque

FIVE_MIN = 300_000

# ---- Parameters (from r2 code + Page 'Round 2' paper-trade spec) ----
P = dict(
    SYMBOL='ETHUSDT',
    # signal: sig.volspike(df, k=12, thr=0.008, mode='mom', tf=0, agg=3)
    K=12.0, THR=0.008, AGG=3, BASE_N=288,          # baseline = median 5m (v*c) over previous 288 bars (24h), x AGG
    # ATR for trail: eng.load5 'atrh' = mean over previous 288 bars of rolling-12-bar (1h) high-low range
    ATR_N=288, H1_N=12,
    # exits: stop ('pct',0.02), ex={'tpR':2,'trail_t':2,'trail_p':3.0,'beR':1,'pfrac':0.5,'p1R':1.0,'maxb':288}
    STOP=0.02, P1R=1.0, PFRAC=0.5, TPR=2.0, BE_R=1.0, BE_OFF=0.001, TRAIL_ATR=3.0, MAXB=288,
    # costs (eng.py): taker 0.05%, maker 0.02%, slippage 0.02% on taker fills; MMR 0.5%
    TAKER=0.0005, MAKER=0.0002, SLIP=0.0002, MMR=0.005,
    # sizing / rules (Page paper-trade spec)
    RISK=0.02, LEV_CAP=3.0, DAY_TGT_USD=100.0, DAY_STOP=0.03, DD_HALVE=0.10, DD_STOP=0.20,
    # maker fill model: 'through' = price must trade strictly through the limit; 'touch' = r2 backtest (<=)
    FILL_RULE='through',
    # post-only: if at placement the best ask (buy) / best bid (sell) is already at or through the limit, a post-only
    # order is rejected -> missed. Needs a live order-book snapshot; unknown (e.g. replay after restart) => not rejected.
    POST_ONLY_REJECT=True,
)

def day_of(t_ms):
    import datetime as dt
    return dt.datetime.fromtimestamp(t_ms/1000, dt.timezone.utc).strftime('%Y-%m-%d')


class Bars:
    """Rolling 5m bar store + r2 indicators."""
    def __init__(self, maxlen=1500):
        self.t = deque(maxlen=maxlen); self.o = deque(maxlen=maxlen); self.h = deque(maxlen=maxlen)
        self.l = deque(maxlen=maxlen); self.c = deque(maxlen=maxlen); self.v = deque(maxlen=maxlen)
        self.qv = deque(maxlen=maxlen); self.h1 = deque(maxlen=maxlen)

    def __len__(self): return len(self.t)
    @property
    def last_t(self): return self.t[-1] if self.t else None

    def append(self, t, o, h, l, c, v):
        if self.t and t <= self.t[-1]: return False
        # exchange-side gaps (outages) are appended as-is, like r2's row-based rolling windows
        self.t.append(t); self.o.append(o); self.h.append(h); self.l.append(l); self.c.append(c); self.v.append(v)
        self.qv.append(v * c)                                    # r2: df['qv']=df.v*df.c
        n = P['H1_N']
        if len(self.h) >= n:
            hs = list(self.h)[-n:]; ls = list(self.l)[-n:]
            self.h1.append(max(hs) - min(ls))
        else:
            self.h1.append(float('nan'))
        return True

    def indicators(self):
        """Indicators for the LAST (just closed) bar i. Returns dict or None if history too short."""
        N = P['BASE_N']; A = P['AGG']; AN = P['ATR_N']
        L = len(self.t)
        if L < max(N, AN) + P['H1_N'] + A: return None
        qv = list(self.qv); h1 = list(self.h1)
        base = statistics.median(qv[L-1-N:L-1])                  # rolling(288).median().shift(1)
        relv = sum(qv[L-A:L]) / (base * A) if base > 0 else float('nan')
        r = self.c[-1] / self.o[-A] - 1.0                        # c / o.shift(agg-1) - 1
        win = h1[L-1-AN:L-1]
        atrh = float('nan') if any(math.isnan(x) for x in win) else sum(win) / AN   # rolling(288).mean().shift(1)
        return dict(base=base, relv=relv, r=r, atrh=atrh)


class Position:
    """One position following eng.sim() exactly. Prices only; caller handles money."""
    def __init__(self, d, e, entry_t, stop_dist=None):
        self.d = d; self.e = e; self.entry_t = entry_t
        self.dist = stop_dist or P['STOP']
        self.stop = e * (1 - d * self.dist)
        self.tp = e * (1 + d * self.dist * P['TPR'])
        self.p1 = e * (1 + d * self.dist * P['P1R'])
        self.rem = 1.0; self.peak = e; self.took = False; self.bars = 0; self.stop_kind = 'stop'
        self.mae = 0.0

    def to_dict(self): return dict(self.__dict__)
    @classmethod
    def from_dict(cls, x):
        p = cls.__new__(cls); p.__dict__.update(x); return p

    def on_bar(self, t, o, h, l, c, atr):
        """Process one closed bar. Returns list of fills (kind, frac, price, liquidity) and done flag."""
        d = self.d; S = P['SLIP']; fills = []
        first = (t == self.entry_t)
        if not first and ((d == 1 and o <= self.stop) or (d == -1 and o >= self.stop)):
            f = o * (1 - d * S); self.mae = max(self.mae, -d * (f / self.e - 1))
            fills.append((self.stop_kind + '_gap', self.rem, f, 'taker')); self.rem = 0.0
            return fills, True
        adv = l if d == 1 else h; fav = h if d == 1 else l
        if (d == 1 and adv <= self.stop) or (d == -1 and adv >= self.stop):
            f = self.stop * (1 - d * S); self.mae = max(self.mae, -d * (f / self.e - 1))
            fills.append((self.stop_kind, self.rem, f, 'taker')); self.rem = 0.0
            return fills, True
        self.mae = max(self.mae, -d * (adv / self.e - 1))
        if P['PFRAC'] > 0 and not self.took and ((d == 1 and fav >= self.p1) or (d == -1 and fav <= self.p1)):
            fills.append(('partial_1R', P['PFRAC'], self.p1, 'maker')); self.rem -= P['PFRAC']; self.took = True
        if P['TPR'] > 0 and ((d == 1 and fav >= self.tp) or (d == -1 and fav <= self.tp)):
            fills.append(('tp_2R', self.rem, self.tp, 'maker')); self.rem = 0.0
            return fills, True
        self.peak = max(self.peak, fav) if d == 1 else min(self.peak, fav)
        if not math.isnan(atr):
            ns = self.peak - d * P['TRAIL_ATR'] * atr
            if (d == 1 and ns > self.stop) or (d == -1 and ns < self.stop): self.stop = ns; self.stop_kind = 'trail'
        if P['BE_R'] > 0 and d * (self.peak / self.e - 1) >= P['BE_R'] * self.dist:
            be = self.e * (1 + d * P['BE_OFF'])
            if (d == 1 and be > self.stop) or (d == -1 and be < self.stop): self.stop = be; self.stop_kind = 'breakeven'
        self.bars += 1
        if self.bars >= P['MAXB']:
            fills.append(('time_24h', self.rem, c * (1 - d * S), 'taker')); self.rem = 0.0
            return fills, True
        return fills, False


class Book:
    """A paper account (money) or a unit 'virtual' ledger. kind: 'maker' or 'taker' entries."""
    def __init__(self, name, eq0, kind, rules=True):
        self.name = name; self.kind = kind; self.rules = rules
        self.eq0 = eq0; self.equity = eq0; self.peak = eq0
        self.killed = False; self.day = None; self.day_start = eq0; self.day_halt = None
        self.pending = None; self.pos = None; self.trade = None

    def to_dict(self):
        x = dict(self.__dict__); x['pos'] = self.pos.to_dict() if self.pos else None; return x
    @classmethod
    def from_dict(cls, x):
        b = cls.__new__(cls); b.__dict__.update(x)
        b.pos = Position.from_dict(x['pos']) if x.get('pos') else None; return b

    # -- day / kill state
    def roll_day(self, t):
        dday = day_of(t)
        if dday != self.day:
            self.day = dday; self.day_start = self.equity; self.day_halt = None
            return True
        return False

    def blocked(self):
        if self.killed: return 'skipped_kill_switch'
        if self.day_halt: return 'skipped_daily_' + self.day_halt
        if self.pos is not None: return 'skipped_in_position'
        if self.pending is not None: return 'skipped_order_pending'
        return None

    def size_mult(self):
        return 0.5 if self.equity <= (1 - P['DD_HALVE']) * self.peak else 1.0

    def notional_for(self):
        m = self.size_mult()
        return min(self.equity * P['RISK'] * m / P['STOP'], P['LEV_CAP'] * self.equity), m

    def place(self, sig_id, d, limit, entry_bar_t):
        notional, m = self.notional_for()
        self.pending = dict(sig_id=sig_id, d=d, limit=limit, bar_t=entry_bar_t, notional=notional, mult=m)
        return self.pending

    def on_bar(self, t, o, h, l, c, atr):
        """Returns list of events (dicts)."""
        ev = []
        if self.pending and self.pending['bar_t'] == t:
            pd_ = self.pending; d = pd_['d']; self.pending = None
            if self.kind == 'maker':
                lim = pd_['limit']
                through = (l < lim) if d == 1 else (h > lim)
                touch = (l <= lim) if d == 1 else (h >= lim)
                filled = through if P['FILL_RULE'] == 'through' else touch
                rej = bool(pd_.get('po_reject')) and P['POST_ONLY_REJECT'] and self.rules   # virtual ledger ignores rejection
                note = 'post_only_reject' if rej else ('' if filled else 'not_traded_through')
                if filled and not rej:
                    self._open(d, lim, t, pd_, 'maker')
                    ev.append(dict(type='fill', book=self.name, sig_id=pd_['sig_id'], px=lim, touch=touch, through=through, note=note))
                else:
                    ev.append(dict(type='missed', book=self.name, sig_id=pd_['sig_id'], px=lim, touch=touch, through=through, note=note))
            else:
                px = o * (1 + d * P['SLIP'])
                self._open(d, px, t, pd_, 'taker')
                ev.append(dict(type='fill', book=self.name, sig_id=pd_['sig_id'], px=px, touch=True, through=True, note=''))
        if self.pos is not None:
            fills, done = self.pos.on_bar(t, o, h, l, c, atr)
            tr = self.trade
            for kind, frac, px, liq in fills:
                q = tr['qty'] * frac
                gross = self.pos.d * (px - self.pos.e) * q
                fee = px * q * (P['MAKER'] if liq == 'maker' else P['TAKER'])
                tr['gross'] += gross; tr['fees'] += fee
                tr['legs'].append(dict(t=t, kind=kind, frac=frac, px=px, liq=liq, gross=gross, fee=fee))
                if self.rules: self.equity += gross - fee
                ev.append(dict(type='exit_leg', book=self.name, sig_id=tr['sig_id'], kind=kind, frac=frac, px=px))
            # liquidation guard (cross margin, eng.acct): adverse excursion beyond 1/L - MMR
            if self.rules and self.pos is not None and tr['lev'] > 0 and self.pos.mae >= 1.0 / tr['lev'] - P['MMR']:
                done = True; tr['liquidated'] = True
            if done:
                ev.append(self._close(t))
        return ev

    def _open(self, d, px, t, pd_, liq):
        notional = pd_['notional']
        qty = notional / px
        fee = notional * (P['MAKER'] if liq == 'maker' else P['TAKER'])
        self.pos = Position(d, px, t)
        self.trade = dict(sig_id=pd_['sig_id'], d=d, entry_t=t, entry_px=px, qty=qty, notional=notional,
                          lev=(notional / self.equity) if self.equity > 0 else 0, mult=pd_['mult'],
                          entry_liq=liq, gross=0.0, fees=fee, funding=0.0, legs=[], liquidated=False,
                          equity_before=self.equity)
        if self.rules: self.equity -= fee

    def apply_funding(self, T, rate, mark):
        """Funding at time T (5m-floored bar open). Long pays positive rate."""
        if self.pos is None or self.pos.entry_t >= T: return None
        q = self.trade['qty'] * self.pos.rem
        amt = self.pos.d * rate * q * mark                       # cost (positive = paid)
        self.trade['funding'] += amt
        if self.rules: self.equity -= amt
        return dict(type='funding', book=self.name, T=T, rate=rate, mark=mark, amount=-amt)

    def _close(self, t):
        tr = self.trade; p = self.pos
        net = tr['gross'] - tr['fees'] - tr['funding']
        if tr.get('liquidated'):
            # lose the whole remaining account (eng.acct behaviour)
            net = -tr['equity_before']; self.equity = 0.0
        legs = tr['legs']
        reason = legs[-1]['kind'] if legs else 'liquidation'
        if tr.get('liquidated'): reason = 'liquidation'
        exit_px = (sum(l['px'] * l['frac'] for l in legs) / sum(l['frac'] for l in legs)) if legs else None
        res = dict(type='close', book=self.name, sig_id=tr['sig_id'], d=tr['d'], entry_t=tr['entry_t'], exit_t=t,
                   entry_px=tr['entry_px'], exit_px=exit_px, qty=tr['qty'], notional=tr['notional'], lev=tr['lev'],
                   mult=tr['mult'], entry_liq=tr['entry_liq'], reason=reason, gross=tr['gross'], fees=tr['fees'],
                   funding=tr['funding'], net=net, net_bp=net / tr['notional'] * 1e4, legs=legs, mae=p.mae)
        self.pos = None; self.trade = None
        if self.rules:
            res['equity_after'] = self.equity
            self.peak = max(self.peak, self.equity)
            dp = self.equity - self.day_start
            if dp >= P['DAY_TGT_USD']: self.day_halt = 'target_+$100'
            elif dp <= -P['DAY_STOP'] * self.day_start: self.day_halt = 'stop_-3pct'
            if self.equity <= (1 - P['DD_STOP']) * self.peak: self.killed = True
            res['day_halt'] = self.day_halt; res['killed'] = self.killed
        return res

    def mtm(self, c):
        if self.pos is None: return self.equity
        return self.equity + self.pos.d * (c - self.pos.e) * self.trade['qty'] * self.pos.rem


class Engine:
    """Drives books bar by bar. funding_fn(T)->(rate, mark) or None for bar open time T."""
    def __init__(self, books, virtual_unit=1000.0):
        self.bars = Bars()
        self.books = books                     # dict name->Book (money books)
        self.virtual = []                      # list of Book (unit, rules=False), one per actionable signal & kind
        self.prev_sig_t = None
        self.unit = virtual_unit

    def state(self):
        return dict(books={k: b.to_dict() for k, b in self.books.items()},
                    virtual=[v.to_dict() for v in self.virtual], prev_sig_t=self.prev_sig_t)

    def load_state(self, st):
        self.books = {k: Book.from_dict(v) for k, v in st['books'].items()}
        self.virtual = [Book.from_dict(v) for v in st.get('virtual', [])]
        self.prev_sig_t = st.get('prev_sig_t')

    def on_bar(self, t, o, h, l, c, v, funding_fn=None, primary='maker_1000', next_sig_id=None, book_snap=None):
        """Append a CLOSED bar and run the full step. Returns (indicators, events, signal or None)."""
        self.bars.append(t, o, h, l, c, v)
        ind = self.bars.indicators()
        atr = ind['atrh'] if ind else float('nan')
        events = []
        allb = list(self.books.values()) + self.virtual
        for b in allb: b.roll_day(t)
        # funding at this bar's open time (paid by positions entered on an earlier bar)
        if funding_fn and any(b.pos is not None and b.pos.entry_t < t for b in allb):
            fr = funding_fn(t)
            if fr:
                rate, mark = fr
                for b in allb:
                    e = b.apply_funding(t, rate, mark)
                    if e: e['virtual'] = not b.rules; events.append(e)
        for b in allb:
            for e in b.on_bar(t, o, h, l, c, atr):
                e['virtual'] = not b.rules; events.append(e)
        # retire finished virtual ledgers
        self.virtual = [b for b in self.virtual if b.pos is not None or b.pending is not None]
        sig = None
        if ind and not math.isnan(ind['atrh']) and ind['relv'] > P['K'] and abs(ind['r']) > P['THR']:
            d = 1 if ind['r'] > 0 else -1
            po = None
            if book_snap:                                    # (bid, ask) seen when the signal bar closed
                bid, ask = book_snap
                po = bool(ask <= c) if d == 1 else bool(bid >= c)
            sig = dict(t=t, d=d, r=ind['r'], relv=ind['relv'], base=ind['base'], close=c, atrh=ind['atrh'],
                       new_cluster=(self.prev_sig_t != t - FIVE_MIN), actions={}, po_reject=po,
                       book=[float(x) for x in book_snap] if book_snap else None)
            self.prev_sig_t = t
            sid = next_sig_id
            for name, b in self.books.items():
                why = b.blocked()
                if why: sig['actions'][name] = why
                else:
                    b.place(sid, d, c, t + FIVE_MIN); b.pending['po_reject'] = po; sig['actions'][name] = 'order_placed_' + b.kind
            pa = sig['actions'].get(primary, '')
            if pa.startswith('order_placed') or pa.startswith('skipped_daily') or pa.startswith('skipped_kill'):
                for kind in ('maker', 'taker'):
                    vb = Book(f'virtual_{kind}', self.unit, kind, rules=False)
                    vb.equity = self.unit; vb.place(sid, d, c, t + FIVE_MIN)
                    vb.pending['notional'] = self.unit; vb.pending['mult'] = 1.0
                    self.virtual.append(vb)
        return ind, events, sig

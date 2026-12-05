#!/usr/bin/env python3
"""
HIP-3 weekend fade — forward paper tracker.

Rule (headline S→M2 k=1 from r12/hl_wk*.py, NOT the tuned S→M3 / Tue 00:00 variant):
  Entry  Sunday 20:00 UTC open
  Exit   Monday 16:00 UTC open
  Signal |log(Sun20/Fri20)| > 1 * daily_sd
         daily_sd = std(last 20d of 4h log returns) * sqrt(6)
  Side   fade (opposite the weekend move)
  Size   1x notional per position, gross ≤ 5x
  Costs  4.5bp taker + 5bp/15bp slip per side (top/bottom half by
         trailing median Fri→Sun notional) + funding over the hold

Public Hyperliquid info API only. No keys, wallet, or live orders.
"""
from __future__ import annotations

import argparse
import json
import pickle
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
import pandas as pd
import requests

DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB = os.path.join(DIR, "fade.db")
API = "https://api.hyperliquid.xyz/info"

# Forward start: first Friday of the paper window (Fri Nov 6 – Mon Nov 9 2026).
START_FRI = pd.Timestamp("2026-11-06 20:00:00", tz="UTC")
BOOKS = (1000.0, 2000.0)
K_SIG = 1.0
FEE = 4.5e-4
SLIP_TOP = 5e-4
SLIP_BOT = 15e-4
MAX_GROSS = 5.0
MIN_PAST_BARS = 60  # same gate as r12/hl_wk.py
PAST_WINDOW = 6 * 20  # 20 days of 4h bars
HOLD_H = {"F": 0, "S": 48, "M2": 68}  # hours after Fri 20:00
DECISION_N = 20
DECISION_EARLY = 10
KEEP_MEAN_BP = 50.0
KEEP_T = 2.0


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
def post(body: dict, retries: int = 6) -> Any:
    last = None
    for k in range(retries):
        try:
            r = requests.post(API, json=body, timeout=30)
            if r.status_code == 429:
                time.sleep(3 * (k + 1))
                continue
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last = e
            time.sleep(2)
    raise RuntimeError(f"HL API failed after retries: {last}")


def fetch_universe() -> list[str]:
    m = post({"type": "metaAndAssetCtxs", "dex": "xyz"})
    return [a["name"] for a in m[0]["universe"]]


def fetch_candles(coin: str, start_ms: int, end_ms: int) -> list[dict]:
    return post(
        {
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": "4h",
                "startTime": start_ms,
                "endTime": end_ms,
            },
        }
    ) or []


def fetch_funding(coin: str, start_ms: int, end_ms: int) -> list[dict]:
    """Paginate fundingHistory; stop once we pass end_ms."""
    out: list[dict] = []
    st = start_ms
    while True:
        batch = post({"type": "fundingHistory", "coin": coin, "startTime": st}) or []
        if not batch:
            break
        for row in batch:
            if row["time"] > end_ms:
                return out
            if row["time"] >= start_ms:
                out.append(row)
        if len(batch) < 500:
            break
        st = batch[-1]["time"] + 1
        if st > end_ms:
            break
        time.sleep(0.15)
    return out


def load_cache_universe(cache_dir: str) -> list[str]:
    meta_path = os.path.join(cache_dir, "xyz_meta.json")
    if os.path.exists(meta_path):
        m = json.load(open(meta_path))
        return [a["name"] for a in m[0]["universe"]]
    names = []
    for fn in sorted(os.listdir(cache_dir)):
        if fn.startswith("xyz_") and fn.endswith(".pkl"):
            names.append("xyz:" + fn[len("xyz_"):-4])
    return names


def load_cache_symbol(cache_dir: str, coin: str) -> tuple[pd.DataFrame, pd.Series]:
    """Replay r12/raw/hl style pickles: {c4, c1, fu}."""
    fn = os.path.join(cache_dir, coin.replace(":", "_") + ".pkl")
    if not os.path.exists(fn):
        return pd.DataFrame(), pd.Series(dtype=float)
    d = pickle.load(open(fn, "rb"))
    return bars_to_frame(d.get("c4") or []), funding_to_series(d.get("fu") or [])


# ---------------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------------
def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS weekends (
            fri_utc TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            reason TEXT,
            n_trades INTEGER,
            scale REAL,
            ret REAL,
            pnl_1000 REAL,
            pnl_2000 REAL,
            eq_1000 REAL,
            eq_2000 REAL,
            processed_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fri_utc TEXT NOT NULL,
            sym TEXT NOT NULL,
            direction TEXT NOT NULL,
            entry_px REAL,
            exit_px REAL,
            W REAL,
            sd REAL,
            gross_bp REAL,
            funding_bp REAL,
            cost_bp REAL,
            net_bp REAL,
            slip_bp REAL,
            wk_ntl REAL,
            FOREIGN KEY (fri_utc) REFERENCES weekends(fri_utc)
        );
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )
    return conn


def meta_get(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def meta_set(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )


def recorded_fridays(conn: sqlite3.Connection) -> set[str]:
    return {r["fri_utc"] for r in conn.execute("SELECT fri_utc FROM weekends")}


def last_equity(conn: sqlite3.Connection) -> tuple[float, float]:
    row = conn.execute(
        "SELECT eq_1000, eq_2000 FROM weekends WHERE status='ok' ORDER BY fri_utc DESC LIMIT 1"
    ).fetchone()
    if row and row["eq_1000"] is not None:
        return float(row["eq_1000"]), float(row["eq_2000"])
    return BOOKS[0], BOOKS[1]


# ---------------------------------------------------------------------------
# Calendar / rule
# ---------------------------------------------------------------------------
def friday_list(start_fri: pd.Timestamp, now: pd.Timestamp) -> list[pd.Timestamp]:
    """Completed Fridays: those whose Mon 16:00 UTC open is in the past."""
    out = []
    fri = start_fri
    while True:
        m2 = fri + pd.Timedelta(hours=HOLD_H["M2"])
        if m2 > now:
            break
        out.append(fri)
        fri = fri + pd.Timedelta(days=7)
    return out


def bars_to_frame(candles: list[dict]) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame()
    df = pd.DataFrame(candles)
    df["t"] = pd.to_datetime(df["t"], unit="ms", utc=True)
    df = df.set_index("t")[["o", "c", "v"]].astype(float)
    df["ntl"] = df["v"] * df["c"]
    return df[~df.index.duplicated(keep="last")].sort_index()


def funding_to_series(rows: list[dict]) -> pd.Series:
    if not rows:
        return pd.Series(dtype=float)
    fu = pd.DataFrame(rows)
    fu["t"] = pd.to_datetime(fu["time"], unit="ms", utc=True)
    return fu.set_index("t")["fundingRate"].astype(float).sort_index()


def process_symbol(
    sym: str,
    df: pd.DataFrame,
    fu: pd.Series,
    fri: pd.Timestamp,
) -> dict | None:
    """Return a trade candidate dict, or None if not eligible / no signal."""
    ts = {k: fri + pd.Timedelta(hours=h) for k, h in HOLD_H.items()}
    if df.empty or not all(t in df.index for t in ts.values()):
        return None
    o = df["o"]
    lr = np.log(df["c"]).diff()
    past = lr[:fri].iloc[-PAST_WINDOW:]
    if len(past) < MIN_PAST_BARS:
        return None
    sd = float(past.std() * np.sqrt(6))
    if not np.isfinite(sd) or sd <= 0:
        return None
    P = {k: float(o[t]) for k, t in ts.items()}
    if any(p <= 0 for p in P.values()):
        return None
    W = math.log(P["S"] / P["F"])
    wk_ntl = float(df["ntl"][ts["F"] : ts["S"]].sum())
    if abs(W) <= K_SIG * sd:
        # eligible but no signal — still useful for liquidity ranking context
        return dict(
            sym=sym,
            signal=False,
            W=W,
            sd=sd,
            entry_px=P["S"],
            exit_px=P["M2"],
            r_S_M2=math.log(P["M2"] / P["S"]),
            f_S_M2=float(fu[ts["S"] : ts["M2"]].sum()) if len(fu) else 0.0,
            wk_ntl=wk_ntl,
        )
    return dict(
        sym=sym,
        signal=True,
        W=W,
        sd=sd,
        entry_px=P["S"],
        exit_px=P["M2"],
        r_S_M2=math.log(P["M2"] / P["S"]),
        f_S_M2=float(fu[ts["S"] : ts["M2"]].sum()) if len(fu) else 0.0,
        wk_ntl=wk_ntl,
    )


def apply_costs_and_size(rows: list[dict], trail_med: dict[str, float]) -> tuple[list[dict], float, float]:
    """
    Rank ALL eligible symbols this weekend by trailing median wk_ntl
    (fallback: this weekend's wk_ntl). Top half of the universe → 5bp slip,
    else 15bp — same construction as r12/hl_wk_ana.py. Then take signals only.
    Returns (trade records, scale, portfolio ret).
    """
    if not rows:
        return [], 1.0, 0.0

    # Liquidity threshold from full eligible universe (not just signals)
    univ_scores = []
    for r in rows:
        m = trail_med.get(r["sym"])
        univ_scores.append(m if m is not None and np.isfinite(m) else r["wk_ntl"])
    med = float(np.nanmedian(np.asarray(univ_scores, float))) if univ_scores else 0.0

    sigs = [r for r in rows if r.get("signal")]
    if not sigs:
        return [], 1.0, 0.0

    trades = []
    rets = []
    for r in sigs:
        m = trail_med.get(r["sym"])
        sc = m if m is not None and np.isfinite(m) else r["wk_ntl"]
        slip = SLIP_TOP if sc >= med else SLIP_BOT
        side = -float(np.sign(r["W"]))
        if side == 0:
            continue
        gross = side * r["r_S_M2"]
        funding_pnl = -side * r["f_S_M2"]  # same as r12: -side*f inside net via side*r - side*f
        # r12: r = side*price_ret - side*funding - 2*(fee+slip)
        net = side * r["r_S_M2"] - side * r["f_S_M2"] - 2 * (FEE + slip)
        cost = 2 * (FEE + slip)
        trades.append(
            dict(
                sym=r["sym"],
                direction="short" if side < 0 else "long",
                entry_px=r["entry_px"],
                exit_px=r["exit_px"],
                W=r["W"],
                sd=r["sd"],
                gross_bp=gross * 1e4,
                funding_bp=(-side * r["f_S_M2"]) * 1e4,
                cost_bp=cost * 1e4,
                net_bp=net * 1e4,
                slip_bp=slip * 1e4,
                wk_ntl=r["wk_ntl"],
                net=net,
            )
        )
        rets.append(net)

    n = len(trades)
    if n == 0:
        return [], 1.0, 0.0
    scale = float(min(1.0, MAX_GROSS / n))
    port_ret = float(sum(rets) * scale)
    return trades, scale, port_ret


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def cmd_run(db_path: str, start_fri: pd.Timestamp, now: pd.Timestamp | None = None, cache_dir: str | None = None) -> int:
    now = now or pd.Timestamp.now(tz="UTC")
    conn = connect(db_path)
    meta_set(conn, "start_fri", start_fri.isoformat())
    meta_set(conn, "rule", "HIP-3 fade S→M2 k=1 (headline; not S→M3)")
    conn.commit()

    done = recorded_fridays(conn)
    fridays = [f for f in friday_list(start_fri, now) if f.isoformat() not in done]
    if not fridays:
        print("no completed weekend yet")
        print(f"  start_fri={start_fri.isoformat()}")
        print(f"  now_utc={now.isoformat()}")
        next_m2 = start_fri + pd.Timedelta(hours=HOLD_H["M2"])
        if not friday_list(start_fri, now):
            print(f"  first exit (Mon 16:00 UTC) at {next_m2.isoformat()}")
            print(f"  = {(next_m2.tz_convert('Asia/Dubai')).strftime('%Y-%m-%d %H:%M %Z')} Dubai")
        conn.close()
        return 0

    print(f"processing {len(fridays)} weekend(s): {fridays[0].date()} .. {fridays[-1].date()}")
    try:
        universe = load_cache_universe(cache_dir) if cache_dir else fetch_universe()
    except Exception as e:
        for fri in fridays:
            _record_skip(conn, fri, f"meta fetch failed: {e}")
        conn.commit()
        conn.close()
        print(f"SKIP all: universe fetch failed: {e}")
        return 1

    print(f"universe size={len(universe)}" + (f"  [cache {cache_dir}]" if cache_dir else "  [live API]"))
    meta_set(conn, "universe_size", str(len(universe)))
    meta_set(conn, "universe_fetched_at", now.isoformat())

    # Fetch window covers sd lookback before first Fri through last exit.
    start_ms = int((fridays[0] - pd.Timedelta(days=35)).timestamp() * 1000)
    end_ms = int((fridays[-1] + pd.Timedelta(hours=HOLD_H["M2"] + 4)).timestamp() * 1000)
    fund_start = int((fridays[0] + pd.Timedelta(hours=HOLD_H["S"] - 1)).timestamp() * 1000)
    fund_end = int((fridays[-1] + pd.Timedelta(hours=HOLD_H["M2"] + 1)).timestamp() * 1000)

    data: dict[str, tuple[pd.DataFrame, pd.Series]] = {}
    fetch_errors = 0
    for i, coin in enumerate(universe):
        sym = coin.split(":")[-1]
        try:
            if cache_dir:
                df, fu = load_cache_symbol(cache_dir, coin)
            else:
                c4 = fetch_candles(coin, start_ms, end_ms)
                time.sleep(0.25)
                fu_rows = fetch_funding(coin, fund_start, fund_end)
                time.sleep(0.25)
                df = bars_to_frame(c4)
                fu = funding_to_series(fu_rows)
            if len(df) >= MIN_PAST_BARS:
                data[sym] = (df, fu)
        except Exception as e:
            fetch_errors += 1
            print(f"  warn {coin}: {e}", flush=True)
        if (i + 1) % 20 == 0:
            print(f"  loaded {i+1}/{len(universe)} ({len(data)} usable)", flush=True)

    if len(data) < 5:
        for fri in fridays:
            _record_skip(conn, fri, f"insufficient symbol data ({len(data)} usable, {fetch_errors} errors)")
        conn.commit()
        conn.close()
        print("SKIP: too few symbols with data")
        return 1

    # Trailing median wk_ntl across prior weekends (built as we go).
    hist_ntl: dict[str, list[float]] = {s: [] for s in data}

    eq1, eq2 = last_equity(conn)
    for fri in fridays:
        fri_key = fri.isoformat()
        rows = []
        missing_critical = 0
        for sym, (df, fu) in data.items():
            ts = {k: fri + pd.Timedelta(hours=h) for k, h in HOLD_H.items()}
            if not all(t in df.index for t in ts.values()):
                missing_critical += 1
                continue
            rec = process_symbol(sym, df, fu, fri)
            if rec is None:
                continue
            rows.append(rec)
            hist_ntl.setdefault(sym, []).append(rec["wk_ntl"])

        if len(rows) < 3:
            _record_skip(
                conn,
                fri,
                f"candle gaps / thin data: only {len(rows)} eligible symbols "
                f"(missing bars on {missing_critical})",
            )
            print(f"  {fri.date()} SKIP thin data ({len(rows)} eligible)")
            continue

        trail_med = {
            s: float(np.median(vs[:-1])) if len(vs) > 1 else (float(vs[0]) if vs else float("nan"))
            for s, vs in hist_ntl.items()
        }
        # For symbols whose only observation is this weekend, use that wk_ntl
        for r in rows:
            if r["sym"] not in trail_med or not np.isfinite(trail_med[r["sym"]]):
                trail_med[r["sym"]] = r["wk_ntl"]

        trades, scale, port_ret = apply_costs_and_size(rows, trail_med)
        pnl1 = eq1 * port_ret
        pnl2 = eq2 * port_ret
        eq1 = eq1 + pnl1
        eq2 = eq2 + pnl2
        now_s = pd.Timestamp.now(tz="UTC").isoformat()
        conn.execute(
            """
            INSERT INTO weekends(fri_utc,status,reason,n_trades,scale,ret,pnl_1000,pnl_2000,eq_1000,eq_2000,processed_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                fri_key,
                "ok",
                None,
                len(trades),
                scale,
                port_ret,
                pnl1,
                pnl2,
                eq1,
                eq2,
                now_s,
            ),
        )
        for t in trades:
            conn.execute(
                """
                INSERT INTO trades(fri_utc,sym,direction,entry_px,exit_px,W,sd,gross_bp,funding_bp,cost_bp,net_bp,slip_bp,wk_ntl)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    fri_key,
                    t["sym"],
                    t["direction"],
                    t["entry_px"],
                    t["exit_px"],
                    t["W"],
                    t["sd"],
                    t["gross_bp"],
                    t["funding_bp"],
                    t["cost_bp"],
                    t["net_bp"],
                    t["slip_bp"],
                    t["wk_ntl"],
                ),
            )
        conn.commit()
        print(
            f"  {fri.date()} ok  trades={len(trades):2d}  scale={scale:.2f}  "
            f"ret={port_ret*1e4:+.1f}bp  eq1=${eq1:.2f}  eq2=${eq2:.2f}"
        )

    meta_set(conn, "last_run_utc", pd.Timestamp.now(tz="UTC").isoformat())
    conn.commit()
    conn.close()
    return 0


def _record_skip(conn: sqlite3.Connection, fri: pd.Timestamp, reason: str) -> None:
    eq1, eq2 = last_equity(conn)
    conn.execute(
        """
        INSERT INTO weekends(fri_utc,status,reason,n_trades,scale,ret,pnl_1000,pnl_2000,eq_1000,eq_2000,processed_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(fri_utc) DO NOTHING
        """,
        (
            fri.isoformat(),
            "skipped",
            reason,
            0,
            None,
            None,
            0.0,
            0.0,
            eq1,
            eq2,
            pd.Timestamp.now(tz="UTC").isoformat(),
        ),
    )


def cmd_report(db_path: str) -> int:
    conn = connect(db_path)
    weeks = list(
        conn.execute("SELECT * FROM weekends ORDER BY fri_utc").fetchall()
    )
    if not weeks:
        print("HIP-3 weekend fade — paper tracker report")
        print("No weekends recorded yet.")
        start = meta_get(conn, "start_fri", START_FRI.isoformat())
        print(f"Start Friday: {start}")
        print("Decision: undecided")
        conn.close()
        return 0

    print("=" * 72)
    print("HIP-3 weekend fade paper tracker  (S→M2 k=1, headline rule)")
    print("=" * 72)
    us = meta_get(conn, "universe_size")
    if us:
        print(f"Universe at last fetch: {us} xyz perps")
    print(f"DB: {db_path}")
    print()

    all_nets: list[float] = []
    ok_weeks = 0
    for w in weeks:
        fri = pd.Timestamp(w["fri_utc"])
        dubai_fri = fri.tz_convert("Asia/Dubai")
        exit_utc = fri + pd.Timedelta(hours=HOLD_H["M2"])
        print("-" * 72)
        print(
            f"Weekend Fri {fri.strftime('%Y-%m-%d %H:%M')} UTC "
            f"({dubai_fri.strftime('%Y-%m-%d %H:%M')} Dubai)  "
            f"→ exit Mon {exit_utc.strftime('%Y-%m-%d %H:%M')} UTC "
            f"({exit_utc.tz_convert('Asia/Dubai').strftime('%Y-%m-%d %H:%M')} Dubai)"
        )
        if w["status"] != "ok":
            print(f"  STATUS: skipped — {w['reason']}")
            continue
        ok_weeks += 1
        trades = list(
            conn.execute(
                "SELECT * FROM trades WHERE fri_utc=? ORDER BY sym", (w["fri_utc"],)
            ).fetchall()
        )
        if not trades:
            print("  No signals (|W| ≤ 1·sd on all eligible names).")
        else:
            print(
                f"  {'sym':<12} {'dir':<6} {'entry':>10} {'exit':>10} "
                f"{'gross_bp':>9} {'net_bp':>8}"
            )
            for t in trades:
                print(
                    f"  {t['sym']:<12} {t['direction']:<6} {t['entry_px']:10.4f} "
                    f"{t['exit_px']:10.4f} {t['gross_bp']:9.1f} {t['net_bp']:8.1f}"
                )
                all_nets.append(t["net_bp"])
        print(
            f"  Weekend P&L:  $1k book {w['pnl_1000']:+.2f}  "
            f"(eq {w['eq_1000']:.2f})   $2k book {w['pnl_2000']:+.2f}  "
            f"(eq {w['eq_2000']:.2f})   scale={w['scale']:.2f}  n={w['n_trades']}"
        )

    print()
    print("=" * 72)
    print("Running totals")
    print("=" * 72)
    n_trades = len(all_nets)
    print(f"  Weekends recorded (ok): {ok_weeks}")
    print(f"  Weekends skipped:       {sum(1 for w in weeks if w['status']!='ok')}")
    print(f"  Trades:                 {n_trades}")
    if n_trades:
        nets = np.asarray(all_nets, float)
        mean_bp = float(nets.mean())
        hit = float((nets > 0).mean())
        # t-stat across trades (same spirit as per-trade mean); also week-level
        if n_trades > 1:
            t_trade = mean_bp / (nets.std(ddof=1) / math.sqrt(n_trades))
        else:
            t_trade = float("nan")
        ok = [w for w in weeks if w["status"] == "ok" and w["ret"] is not None]
        week_rets = np.asarray([w["ret"] for w in ok], float)
        if len(week_rets) > 2 and week_rets.std(ddof=1) > 0:
            t_week = float(
                week_rets.mean() / (week_rets.std(ddof=1) / math.sqrt(len(week_rets)))
            )
        else:
            t_week = float("nan")
        print(f"  Avg net bp / trade:     {mean_bp:+.1f}")
        print(f"  Win rate:               {hit*100:.1f}%")
        print(f"  t-stat (per trade):     {t_trade:.2f}")
        print(f"  t-stat (per week ret):  {t_week:.2f}")
    else:
        mean_bp = float("nan")
        t_trade = float("nan")
        print("  Avg net bp / trade:     n/a")
        print("  Win rate:               n/a")
        print("  t-stat:                 n/a")

    last = [w for w in weeks if w["status"] == "ok"]
    if last:
        print(f"  Equity $1k book:        ${last[-1]['eq_1000']:.2f}")
        print(f"  Equity $2k book:        ${last[-1]['eq_2000']:.2f}")

    print()
    print("Decision rule")
    print(
        f"  KEEP if after {DECISION_N} weekends: avg net ≥ +{KEEP_MEAN_BP:.0f}bp/trade and t ≥ {KEEP_T}"
    )
    print(
        f"  DROP early if after {DECISION_EARLY} weekends: avg net ≤ 0"
    )
    decision = "undecided"
    if ok_weeks >= DECISION_EARLY and n_trades and mean_bp <= 0:
        decision = "DROP (flat/negative after 10 weekends)"
    if ok_weeks >= DECISION_N and n_trades:
        if mean_bp >= KEEP_MEAN_BP and t_trade >= KEEP_T:
            decision = "KEEP"
        elif mean_bp <= 0:
            decision = "DROP"
        else:
            decision = (
                f"undecided after {DECISION_N} "
                f"(avg {mean_bp:+.1f}bp, t={t_trade:.2f}; need ≥+{KEEP_MEAN_BP:.0f}bp & t≥{KEEP_T})"
            )
    print(f"  Progress: {ok_weeks}/{DECISION_N} weekends → {decision}")
    conn.close()
    return 0


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="HIP-3 weekend fade paper tracker")
    p.add_argument("cmd", choices=["run", "report"], help="run | report")
    p.add_argument("--db", default=DEFAULT_DB, help="SQLite path")
    p.add_argument(
        "--start",
        default=None,
        help="Override start Friday YYYY-MM-DD (UTC 20:00). Default 2026-11-06.",
    )
    p.add_argument(
        "--now",
        default=None,
        help="Override 'now' as ISO UTC timestamp (for tests).",
    )
    p.add_argument(
        "--cache-dir",
        default=None,
        help="Replay local r12-style pickles instead of live API (tests only).",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if args.start:
        start = pd.Timestamp(args.start, tz="UTC")
        if start.hour == 0 and start.minute == 0:
            start = start + pd.Timedelta(hours=20)
    else:
        start = START_FRI
    now = pd.Timestamp(args.now, tz="UTC") if args.now else pd.Timestamp.now(tz="UTC")
    if args.cmd == "run":
        return cmd_run(args.db, start, now, cache_dir=args.cache_dir)
    return cmd_report(args.db)


if __name__ == "__main__":
    sys.exit(main())

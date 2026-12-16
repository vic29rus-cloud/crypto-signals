#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
BYBIT SWEEP SCANNER v25 — DUAL + AUTO (единый файл, FIXED)
  --mode backtest  оптимизация на длинной истории, walk-forward IS/OOS
  --mode scan      боевой сканер: вход по закрытию 15m из WS, выход по WS-тикам
  --mode auto      супервизор: сам бэктестит, валидирует, перезапускает, откатывает
"""
import os, sys, json, time, math, logging, logging.handlers, threading, signal, argparse
import itertools, queue, subprocess, shutil, re as _re
from collections import deque
from datetime import datetime, timezone, timedelta
import requests, pandas as pd, numpy as np
try:
    import websocket
except ImportError:
    websocket = None

WORK_DIR = os.path.dirname(os.path.abspath(__file__))
PARAMS_FILE = os.path.join(WORK_DIR, "best_params.json")
CACHE_DIR = os.path.join(WORK_DIR, "hist_cache")
LOG_FILE = os.path.join(WORK_DIR, "sweep_v25.log")
STATE_FILE = os.path.join(WORK_DIR, "state_v25.json")
TRADES_FILE = os.path.join(WORK_DIR, "trades_v25.json")
CB_FILE = os.path.join(WORK_DIR, "cb_v25.json")
SUBS_FILE = os.path.join(WORK_DIR, "subscribers_v25.json")
BT_RESULTS_FILE = os.path.join(WORK_DIR, "backtest_results_v25.json")
os.makedirs(CACHE_DIR, exist_ok=True)

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
BASE_URL = "https://api.bybit.com"
WS_URL = "wss://stream.bybit.com/v5/public/spot"
SESSION = requests.Session()

TF, CANDLE_SEC = "15", 900
CANDLE_MS = CANDLE_SEC * 1000
INTERVAL_MS = {"15": 900_000, "60": 3_600_000, "240": 14_400_000, "D": 86_400_000}

TOP_N, MIN_TURNOVER_USDT, MIN_PRICE = 400, 300_000, 0.00001
UNIVERSE_REFRESH_S = 6 * 3600
STABLE_BASES = {"EUR","GBP","JPY","AUD","CAD","CHF","TRY","BRL","MXN","INR","SGD","HKD","ZAR","NZD",
 "NOK","SEK","USDC","DAI","TUSD","FDUSD","PYUSD","USDD","USDE","USDS","RLUSD","USDX","USD1","GUSD",
 "BUSD","USDP","USTC","USDY","SUSD","LUSD","FRAX","WUSD","XUSD","DUSD","AUSD","USDF","USD0","EURT",
 "EURS","EURI","USDR","USDTB","EURQ","EUROP","FRNT","BRL1","XAUT","PAXG","BTC","ETH"}

DEFAULTS = {
    "accum_lookback": 20, "accum_range_atr": 4.0, "sweep_lookback": 10, "sweep_pen_atr": 0.3,
    "rsi": [40, 80], "adx": [10, 60], "vol": 1.1, "cvd": False, "trend15": True,
    "guards": True, "guards_side": "both", "allow_long": True, "allow_short": True,
    "stop_atr": 2.0, "tp_rr": 1.5, "hold_candles": 40, "min_stop_pct": 0.30,
    "be_at_r": 1.0, "be_offset_r": 0.1, "trail_atr": 2.5, "fee_pct": 0.24,
}

# ---- бэктест ----
BT_TOP_N, BT_DAYS, BT_MIN_TURNOVER = 50, 180, 300_000
BT_OOS_FRACTION = 0.30
BT_MIN_IS_TRADES, BT_MIN_OOS_TRADES, BT_MIN_PF = 40, 25, 1.15
TEST_STOP_ATR = [1.5, 2.0, 2.5]
TEST_TP_RR = [1.0, 1.5, 2.0, 2.5]
TEST_HOLD = [20, 40, 64]
TEST_MIN_STOP_PCT = [0.0, 0.30, 0.60]
TEST_RSI = [(30, 80), (40, 80), (30, 90)]
TEST_ADX = [(10, 60), (15, 55), (20, 60)]
TEST_VOL = [1.0, 1.1, 1.2]
TEST_CVD = [False, True]
TEST_TREND15 = [True, False]
TEST_SIDES = [(True, True), (False, True), (True, False)]
TEST_GUARDS_SIDE = ["both", "long"]

BTC_DROP_6H_PCT, BTC_ADX_BLOCK = -3.5, 50
BREADTH_MED_BLOCK, BREADTH_MED_UNBLOCK = 38.0, 42.0
BREADTH_LOW_PCT, BREADTH_MIN_SAMPLES = 60.0, 20

logger = logging.getLogger("sweep-v25")

def setup_logging(level=logging.INFO, logfile=None):
    for h in list(logger.handlers): logger.removeHandler(h)
    logger.setLevel(level)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.handlers.RotatingFileHandler(logfile or LOG_FILE, maxBytes=5_000_000,
                                              backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt); logger.addHandler(fh)
    sh = logging.StreamHandler(); sh.setFormatter(fmt); logger.addHandler(sh)

def now_ms(): return int(time.time() * 1000)

def _rj(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f: return json.load(f)
    except Exception: return {} if default is None else default

def _wj(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)

def load_params(path=None):
    p = json.loads(json.dumps(DEFAULTS)); f = path or PARAMS_FILE
    if os.path.exists(f):
        data = _rj(f); src = data.get("params", data)
        for k in DEFAULTS:
            if k in src: p[k] = src[k]
        p["_source"] = os.path.basename(f); p["_generated"] = data.get("generated_utc", "?")
    else:
        p["_source"] = "defaults"
    if p.get("guards_side") not in ("both", "long", "short"): p["guards_side"] = "both"
    return p

def save_params(P, metrics=None, path=None):
    f = path or PARAMS_FILE
    _wj(f, {"generated_utc": datetime.now(timezone.utc).isoformat(),
            "params": {k: P[k] for k in DEFAULTS}, "metrics": metrics or {}})
    return f

# ==================== ДАННЫЕ ====================
def api_get(path, params, timeout=15, retries=4):
    for a in range(retries):
        try:
            r = SESSION.get(BASE_URL + path, params=params, timeout=timeout)
            if r.status_code == 429: time.sleep(1.5 * (a + 1)); continue
            j = r.json()
            if j.get("retCode") == 0: return j
            time.sleep(0.5)
        except Exception: time.sleep(0.8 * (a + 1))
    return None

def _rows(rows):
    out = []
    for x in rows:
        try: out.append({"start": int(x[0]), "open": float(x[1]), "high": float(x[2]),
                         "low": float(x[3]), "close": float(x[4]), "volume": float(x[5])})
        except Exception: continue
    return out

def fetch_klines(symbol, interval=TF, limit=300, end=None):
    pr = {"category": "spot", "symbol": symbol, "interval": interval,
          "limit": int(min(max(limit, 1), 1000))}
    if end: pr["end"] = int(end)
    j = api_get("/v5/market/kline", pr)
    if not j: return None
    rows = j.get("result", {}).get("list", [])
    if not rows: return None
    df = pd.DataFrame(_rows(list(reversed(rows))))
    return df if len(df) else None

def fetch_history(symbol, interval=TF, days=180, use_cache=True, cache_ttl=6*3600):
    need = int(days * 86400 / (INTERVAL_MS[interval] / 1000)) + 5
    cf = os.path.join(CACHE_DIR, f"{symbol}_{interval}_{days}.csv")
    if use_cache and os.path.exists(cf) and time.time() - os.path.getmtime(cf) < cache_ttl:
        try:
            df = pd.read_csv(cf)
            if len(df) > 50: return df
        except Exception: pass
    bound = now_ms() - days * 86_400_000
    end, chunks, got = None, [], 0
    while got < need:
        pr = {"category": "spot", "symbol": symbol, "interval": interval, "limit": 1000, "start": bound}
        if end: pr["end"] = end
        j = api_get("/v5/market/kline", pr)
        if not j: break
        rows = j.get("result", {}).get("list", [])
        if not rows: break
        part = _rows(rows)
        if not part: break
        chunks.extend(part); got += len(part)
        oldest = min(r["start"] for r in part)
        if oldest <= bound or len(part) < 2: break
        end = oldest - 1; time.sleep(0.09)
    if not chunks: return None
    df = pd.DataFrame(chunks).drop_duplicates("start").sort_values("start").tail(need).reset_index(drop=True)
    try: df.to_csv(cf, index=False)
    except Exception: pass
    return df

def drop_forming(df, interval=TF):
    if df is None or len(df) < 2: return df
    if int(df["start"].iloc[-1]) + INTERVAL_MS[interval] > now_ms():
        return df.iloc[:-1].reset_index(drop=True)
    return df

def get_universe(top_n=TOP_N, min_turnover=MIN_TURNOVER_USDT):
    j = api_get("/v5/market/tickers", {"category": "spot"})
    if not j: return []
    pairs = []
    for it in j.get("result", {}).get("list", []):
        s = it.get("symbol", "")
        if not s.endswith("USDT"): continue
        b = s[:-4]
        if b in STABLE_BASES or b.endswith("USD"): continue
        try: price = float(it.get("lastPrice", 0)); turn = float(it.get("turnover24h", 0) or 0)
        except Exception: continue
        if price >= MIN_PRICE and turn >= min_turnover: pairs.append((s, turn))
    pairs.sort(key=lambda x: x[1], reverse=True)
    return [s for s, _ in pairs[:top_n]]

# ==================== ИНДИКАТОРЫ / СЕТАП ====================
def ema(s, p): return s.ewm(span=p, adjust=False).mean()

def rsi(s, p=14):
    d = s.diff()
    g = d.where(d > 0, 0.0).rolling(p).mean()
    l = (-d.where(d < 0, 0.0)).rolling(p).mean()
    return 100 - 100 / (1 + g / l.replace(0, np.nan))

def atr(df, p=14):
    tr = pd.concat([df["high"] - df["low"], (df["high"] - df["close"].shift()).abs(),
                    (df["low"] - df["close"].shift()).abs()], axis=1).max(axis=1)
    return tr.rolling(p).mean()

def adx(df, p=14):
    h, l, c = df["high"], df["low"], df["close"]
    pdm = h.diff().where((h.diff() > -l.diff()) & (h.diff() > 0), 0.0)
    mdm = -l.diff().where((-l.diff() > h.diff()) & (-l.diff() > 0), 0.0)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    a = tr.rolling(p).mean()
    pdi = 100 * pdm.rolling(p).mean() / a.replace(0, np.nan)
    mdi = 100 * mdm.rolling(p).mean() / a.replace(0, np.nan)
    return (100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)).rolling(p).mean()

def prepare(df, P):
    d = df.copy()
    d["atr"] = atr(d); d["rsi"] = rsi(d["close"]); d["adx"] = adx(d)
    d["ema9"] = ema(d["close"], 9); d["ema21"] = ema(d["close"], 21)
    d["vol_ratio"] = d["volume"] / d["volume"].rolling(20).mean().replace(0, np.nan)
    rng = (d["high"] - d["low"]).replace(0, np.nan)
    d["cvd"] = (d["volume"] * ((d["close"] - d["open"]) / rng).fillna(0).clip(-1, 1)).rolling(20).sum()
    k, n = int(P["sweep_lookback"]), int(P["accum_lookback"])
    d["acc_hi"] = d["high"].shift(k).rolling(n).max()
    d["acc_lo"] = d["low"].shift(k).rolling(n).min()
    return d

def setup_at(d, i, P):
    if d is None or i < 40 or i >= len(d): return None
    r = d.iloc[i]
    a, hi, lo = float(r["atr"]), float(r["acc_hi"]), float(r["acc_lo"])
    if not all(math.isfinite(v) for v in (a, hi, lo, float(r["rsi"]), float(r["adx"]), float(r["vol_ratio"]))):
        return None
    if a <= 0 or hi <= lo or (hi - lo) / a > P["accum_range_atr"]: return None
    k = int(P["sweep_lookback"]); w = d.iloc[i - k + 1: i + 1]
    mh, ml, cl = float(w["high"].max()), float(w["low"].min()), float(r["close"])
    pen = P["sweep_pen_atr"] * a
    up, dn = mh - hi, lo - ml
    s_ok = up > pen and cl < hi
    l_ok = dn > pen and cl > lo
    if s_ok and l_ok: side, lvl = ("short", mh) if up >= dn else ("long", ml)
    elif s_ok: side, lvl = "short", mh
    elif l_ok: side, lvl = "long", ml
    else: return None
    if side == "short" and not P.get("allow_short", True): return None
    if side == "long" and not P.get("allow_long", True): return None
    return {"i": i, "ts": int(r["start"]), "entry": cl, "side": side, "sweep_level": lvl, "atr": a,
            "rsi": float(r["rsi"]), "adx": float(r["adx"]), "vol_ratio": float(r["vol_ratio"]),
            "cvd": float(r["cvd"]), "acc_hi": hi, "acc_lo": lo,
            "trend15": bool(r["ema9"] < r["ema21"] if side == "short" else r["ema9"] > r["ema21"])}

def passes_filters(s, P):
    if P["trend15"] and not s["trend15"]: return False
    if not (P["rsi"][0] <= s["rsi"] <= P["rsi"][1]): return False
    if not (P["adx"][0] <= s["adx"] <= P["adx"][1]): return False
    if s["vol_ratio"] < P["vol"]: return False
    if P["cvd"]:
        if s["side"] == "short" and s["cvd"] >= 0: return False
        if s["side"] == "long" and s["cvd"] <= 0: return False
    return True

def guard_blocks(side, P, g_ok):
    if not P["guards"] or g_ok: return False
    m = P.get("guards_side", "both")
    return True if m == "both" else (side == m)

def build_levels(side, entry, sweep_level, atr_value, P):
    if entry <= 0 or atr_value <= 0 or sweep_level <= 0: return None
    if side == "short":
        stop = sweep_level + P["stop_atr"] * atr_value
        if stop <= entry: return None
        risk = stop - entry; target = entry - risk * P["tp_rr"]
    else:
        stop = sweep_level - P["stop_atr"] * atr_value
        if stop >= entry: return None
        risk = entry - stop; target = entry + risk * P["tp_rr"]
    return {"stop": float(stop), "target": float(target), "risk": float(risk),
            "risk_pct": float(risk / entry * 100.0), "rr": float(P["tp_rr"])}

def build_signal(symbol, s, P, g_ok=True):
    if not passes_filters(s, P) or guard_blocks(s["side"], P, g_ok): return None
    lv = build_levels(s["side"], s["entry"], s["sweep_level"], s["atr"], P)
    if not lv or lv["risk_pct"] < P["min_stop_pct"] - 1e-9: return None
    if lv["risk_pct"] > 8.0: return None
    
    # Считаем потенциальную прибыль в процентах
    if s["side"] == "short":
        tp_pct = (s["entry"] - lv["target"]) / s["entry"] * 100
    else:
        tp_pct = (lv["target"] - s["entry"]) / s["entry"] * 100
        
    # ФИЛЬТР: Если тейк меньше 10%, пропускаем сетап
    if tp_pct < 10.0:
        return None
        
    return {"symbol": symbol, "side": s["side"], "entry": s["entry"], "sweep_level": s["sweep_level"],
            "atr": s["atr"], "expires": time.time() + 1800, "rsi": s["rsi"], "adx": s["adx"],
            "vol_ratio": s["vol_ratio"], **lv}

# ==================== ДВИЖОК ПОЗИЦИИ ====================
def new_position(entry, stop, target, risk, atr_ref, entry_ts, side):
    return {"entry": float(entry), "stop": float(stop), "initial_stop": float(stop), "side": side,
            "target": float(target), "risk": float(risk), "atr_ref": float(atr_ref),
            "entry_ts": float(entry_ts), "lowest": float(entry), "highest": float(entry),
            "be_moved": False, "closed": False, "exit_price": 0.0, "exit_reason": "", "exit_ts": 0.0}

def _close_pos(pos, price, ts, reason):
    pos["closed"] = True; pos["exit_price"] = float(price)
    pos["exit_reason"] = reason; pos["exit_ts"] = float(ts)
    return pos

def advance_position(pos, price, now_ts, P, check_time=True):
    if pos.get("closed") or not price or price <= 0: return None
    e, risk, ar, side = pos["entry"], pos["risk"], pos["atr_ref"], pos["side"]
    if e <= 0 or risk <= 0 or ar <= 0: return None
  
# Проверяем, открыта ли сделка в выходные (для лонгов)  
    is_weekend_long = False
    if pos.get("side") == "long":
        try:
            ts = pos["entry_ts"]
            if ts > 1e11: ts = ts / 1000.0  # бэктест хранит мс, live — секунды
            entry_wd = datetime.fromtimestamp(ts, timezone.utc).weekday()
            is_weekend_long = entry_wd >= 5
        except (OverflowError, OSError, ValueError):
            is_weekend_long = False

    # Жесткий тайм-стоп для всех (48 часов = 3 * hold)
    if check_time and (now_ts - pos["entry_ts"]) >= P["hold_candles"] * CANDLE_SEC * 3:
        return _close_pos(pos, price, now_ts, "time_max")
        
    # Обычный тайм-стоп (16 часов), если не в BE и не выходной лонг
    if check_time and not pos.get("be_moved", False) and not is_weekend_long and (now_ts - pos["entry_ts"]) >= P["hold_candles"] * CANDLE_SEC:
        return _close_pos(pos, price, now_ts, "time")
        
    if side == "short":
        if price < pos["lowest"]: pos["lowest"] = float(price)
        if price >= pos["stop"]: return _close_pos(pos, pos["stop"], now_ts, "be" if pos["be_moved"] else "sl")
        if price <= pos["target"]: return _close_pos(pos, pos["target"], now_ts, "tp")
        if not pos["be_moved"] and price <= e - P["be_at_r"] * risk:
            ns = min(pos["stop"], e - P["be_offset_r"] * risk)
            if ns < pos["stop"]: pos["stop"] = ns; pos["be_moved"] = True
        if pos["be_moved"] and P["trail_atr"] > 0:
            ns = pos["lowest"] + P["trail_atr"] * ar
            if ns < pos["stop"]: pos["stop"] = min(ns, e - P["be_offset_r"] * risk)
    else:
        if price > pos["highest"]: pos["highest"] = float(price)
        if price <= pos["stop"]: return _close_pos(pos, pos["stop"], now_ts, "be" if pos["be_moved"] else "sl")
        if price >= pos["target"]: return _close_pos(pos, pos["target"], now_ts, "tp")
        if not pos["be_moved"] and price >= e + P["be_at_r"] * risk:
            ns = max(pos["stop"], e + P["be_offset_r"] * risk)
            if ns > pos["stop"]: pos["stop"] = ns; pos["be_moved"] = True
        if pos["be_moved"] and P["trail_atr"] > 0:
            ns = pos["highest"] - P["trail_atr"] * ar
            if ns > pos["stop"]: pos["stop"] = max(ns, e + P["be_offset_r"] * risk)
    return None

def simulate_setup(s, fut, P):
    lv = build_levels(s["side"], s["entry"], s["sweep_level"], s["atr"], P)
    if lv is None or lv["risk_pct"] > 8.0 or fut is None or len(fut) == 0: return None
    e = s["entry"]
    tp_pct = ((e - lv["target"]) if s["side"] == "short" else (lv["target"] - e)) / e * 100
    if tp_pct < 10.0: return None
    ets = s["ts"] + CANDLE_SEC
    pos = new_position(s["entry"], lv["stop"], lv["target"], lv["risk"], s["atr"], ets, s["side"])
    n = min(int(P["hold_candles"]) * 3, len(fut))
    short = s["side"] == "short"
    for j in range(n):
        hi, lo, cl = float(fut[j, 0]), float(fut[j, 1]), float(fut[j, 2])
        ts = ets + (j + 1) * CANDLE_SEC
        first, second = (hi, lo) if short else (lo, hi)
        if advance_position(pos, first, ts, P, False): break
        if advance_position(pos, second, ts, P, False): break
        if advance_position(pos, cl, ts, P, True): break
    if not pos["closed"]:
        _close_pos(pos, float(fut[n - 1, 2]), ets + n * CANDLE_SEC, "end")
    gross_r = ((s["entry"] - pos["exit_price"]) if short else (pos["exit_price"] - s["entry"])) / lv["risk"]
    cost_r = (P["fee_pct"] / 100.0 * s["entry"]) / lv["risk"]
    return {"r": gross_r - cost_r, "gross_r": gross_r, "reason": pos["exit_reason"], "ts": s["ts"]}

# ==================== GUARDS ====================
def btc_guard_series(df):
    c = df["close"]
    chg6 = (c / c.shift(24) - 1.0) * 100.0
    bad_drop = (chg6 <= BTC_DROP_6H_PCT) & chg6.notna()
    bad_trend = (ema(c, 9) < ema(c, 21)) & (adx(df) > BTC_ADX_BLOCK)
    return pd.Series((~(bad_drop | bad_trend.fillna(False))).values, index=df["start"].values)

def breadth_guard_series(rsi_map):
    panel = pd.DataFrame(rsi_map).sort_index()
    med = panel.median(axis=1).values
    cnt = panel.notna().sum(axis=1).values
    low = (panel < 40).sum(axis=1).values / np.where(cnt > 0, cnt, 1) * 100.0
    ok = np.ones(len(med), dtype=bool); blocked = False
    for i in range(len(med)):
        m, l, n = med[i], low[i], cnt[i]
        if n < BREADTH_MIN_SAMPLES or not np.isfinite(m): ok[i] = True; continue
        if blocked:
            if m >= BREADTH_MED_UNBLOCK and l <= BREADTH_LOW_PCT: blocked = False
        elif m < BREADTH_MED_BLOCK or l > BREADTH_LOW_PCT: blocked = True
        ok[i] = not blocked
    return pd.Series(ok, index=panel.index.values), panel.index.values

# ==================== МЕТРИКИ ====================
def metrics_from(r):
    r = np.asarray(r, dtype=float); r = r[np.isfinite(r)]; n = int(len(r))
    if n == 0: return None
    wins = r[r > 0]; gp = float(wins.sum()); gl = float(-r[r <= 0].sum())
    eq = np.cumsum(r); dd = float(np.max(np.maximum.accumulate(eq) - eq))
    return {"trades": n, "wr": round(len(wins) / n * 100.0, 1), "pnl_r": round(float(r.sum()), 2),
            "exp": round(float(r.mean()), 4), "pf": round(min(gp / gl if gl > 1e-9 else 99.0, 99.0), 3),
            "dd_r": round(dd, 2)}

def _fmt_m(m):
    if not m: return "нет сделок"
    return (f"n={m['trades']:<4d} WR={m['wr']:>5.1f}%  PF={m['pf']:>5.2f}  "
            f"exp={m['exp']:+.3f}R  PnL={m['pnl_r']:+7.1f}R  DD={m['dd_r']:.1f}R")

def evaluate_single(P, setups, split_ts):
    rs, ts = [], []
    for s in setups:
        if not passes_filters(s, P) or guard_blocks(s["side"], P, s["guard"]): continue
        lv = build_levels(s["side"], s["entry"], s["sweep_level"], s["atr"], P)
        if not lv or lv["risk_pct"] < P["min_stop_pct"] - 1e-9: continue
        if lv["risk_pct"] > 8.0: continue
        r = simulate_setup(s, s["future"], P)
        if r: rs.append(r["r"]); ts.append(r["ts"])
    if not rs: return None, None, None
    ra, ta = np.array(rs), np.array(ts)
    return metrics_from(ra), metrics_from(ra[ta < split_ts]), metrics_from(ra[ta >= split_ts])

# ==================== BACKTEST ====================
def run_backtest(days=BT_DAYS, top_n=BT_TOP_N, use_cache=True, quick=False,
                 params_path=PARAMS_FILE, baseline_path=None):
    t0 = time.time(); base = load_params(params_path if os.path.exists(params_path) else None)
    base["allow_long"] = base["allow_short"] = True
    print("=" * 84)
    print(f"🚀 BACKTEST v25 DUAL | {days} сут | топ-{top_n} по обороту | OOS {int(BT_OOS_FRACTION*100)}%")
    print("=" * 84)
    stops = [2.0] if quick else TEST_STOP_ATR
    tps = [1.5] if quick else TEST_TP_RR
    holds = [40] if quick else TEST_HOLD
    msps = [0.30] if quick else TEST_MIN_STOP_PCT
    rsis = [(40, 80)] if quick else TEST_RSI
    adxs = [(10, 60)] if quick else TEST_ADX
    vols = [1.1] if quick else TEST_VOL
    cvds = [False] if quick else TEST_CVD
    trs = [True] if quick else TEST_TREND15
    sides = [(True, True)] if quick else TEST_SIDES
    gsides = ["both"] if quick else TEST_GUARDS_SIDE
    max_hold = max(holds) * 3

    pairs = get_universe(top_n, BT_MIN_TURNOVER)
    if not pairs: print("❌ Вселенная пуста"); return None
    print(f"📋 Пар: {len(pairs)}")

    lo_rsi, hi_rsi = min(r[0] for r in rsis), max(r[1] for r in rsis)
    lo_adx, hi_adx = min(r[0] for r in adxs), max(r[1] for r in adxs)
    lo_vol = min(vols)
    need_tr, need_cvd = (False not in trs), (False not in cvds)

    setups, rsi_map = [], {}
    for idx, sym in enumerate(pairs, 1):
        try:
            df = drop_forming(fetch_history(sym, TF, days, use_cache), TF)
            if df is None or len(df) < 500: continue
            d = prepare(df, base)
            rsi_map[sym] = pd.Series(d["rsi"].values, index=d["start"].values)
            for i in range(40, len(d) - max_hold - 1):
                s = setup_at(d, i, base)
                if not s: continue
                if not (lo_rsi <= s["rsi"] <= hi_rsi and lo_adx <= s["adx"] <= hi_adx): continue
                if s["vol_ratio"] < lo_vol: continue
                if need_tr and not s["trend15"]: continue
                if need_cvd and ((s["side"] == "short" and s["cvd"] >= 0) or
                                 (s["side"] == "long" and s["cvd"] <= 0)): continue
                s["symbol"] = sym
                s["future"] = d.iloc[i+1:i+1+max_hold][["high","low","close"]].to_numpy(dtype=np.float32)
                setups.append(s)
            del d, df
        except Exception as e:
            print(f"   ⚠️ {sym}: {e}")
        if idx % 10 == 0 or idx == len(pairs):
            print(f"   [{idx}/{len(pairs)}] сетапов {len(setups)}  ({time.time()-t0:.0f}s)")
        time.sleep(0.03)
    if not setups: print("❌ Сетапов нет"); return None

    dfb = drop_forming(fetch_history("BTCUSDT", TF, days, use_cache), TF)
    bok = btc_guard_series(dfb) if dfb is not None and len(dfb) > 50 else pd.Series(dtype=bool)
    br_ok, br_idx = breadth_guard_series(rsi_map)
    guard = pd.Series(True, index=br_idx)
    if len(bok): guard = guard & bok.reindex(br_idx).fillna(True).astype(bool)
    guard = guard & br_ok
    gmap = dict(zip(guard.index.values, guard.values))
    for s in setups: s["guard"] = bool(gmap.get(s["ts"], True))

    setups.sort(key=lambda x: x["ts"])
    ts_min, ts_max = setups[0]["ts"], setups[-1]["ts"]
    split_ts = ts_min + int((ts_max - ts_min) * (1.0 - BT_OOS_FRACTION))
    n = len(setups)
    print(f"📅 {datetime.fromtimestamp(ts_min/1000, timezone.utc):%Y-%m-%d} → "
          f"{datetime.fromtimestamp(ts_max/1000, timezone.utc):%Y-%m-%d} | сетапов {n}")
    print(f"🛡 Guard-блок: {100.0*(1-guard.mean()):.1f}% времени | "
          f"LONG {sum(1 for s in setups if s['side']=='long')} / SHORT {sum(1 for s in setups if s['side']=='short')}")

    ts_a = np.array([s["ts"] for s in setups], dtype=np.int64)
    rsi_a = np.array([s["rsi"] for s in setups]); adx_a = np.array([s["adx"] for s in setups])
    vol_a = np.array([s["vol_ratio"] for s in setups]); cvd_a = np.array([s["cvd"] for s in setups])
    tr_a = np.array([s["trend15"] for s in setups], dtype=bool)
    gd_a = np.array([s["guard"] for s in setups], dtype=bool)
    side_a = np.array([s["side"] for s in setups])
    is_a, oos_a = ts_a < split_ts, ts_a >= split_ts
    is_short = side_a == "short"

    rp = {}
    for sa in stops:
        Ps = dict(base); Ps["stop_atr"] = sa
        arr = np.full(n, np.nan)
        for k, s in enumerate(setups):
            lv = build_levels(s["side"], s["entry"], s["sweep_level"], s["atr"], Ps)
            if lv: arr[k] = lv["risk_pct"]
        rp[sa] = arr

    risk_combos = list(itertools.product(stops, tps, holds))
    print(f"⚙️ Симуляций: {n} × {len(risk_combos)} = {n*len(risk_combos):,}")
    sim = {}
    for ci, (sa, tp, hc) in enumerate(risk_combos, 1):
        P2 = dict(base); P2.update(stop_atr=sa, tp_rr=tp, hold_candles=hc)
        out = np.full(n, np.nan)
        for k, s in enumerate(setups):
            r = simulate_setup(s, s["future"], P2)
            if r: out[k] = r["r"]
        sim[(sa, tp, hc)] = out
        if ci % 6 == 0 or ci == len(risk_combos):
            print(f"   симуляция {ci}/{len(risk_combos)}  ({time.time()-t0:.0f}s)")

    filt = []
    for rsi_r, adx_r, vol, cvd_req, tr_req in itertools.product(rsis, adxs, vols, cvds, trs):
        for al, ash in sides:
            filt.append((rsi_r, adx_r, vol, cvd_req, tr_req, False, al, ash, "both"))
            for gs in gsides:
                filt.append((rsi_r, adx_r, vol, cvd_req, tr_req, True, al, ash, gs))
    print(f"🔄 Комбинаций фильтров: {len(filt)}")

    results = []
    for rsi_r, adx_r, vol, cvd_req, tr_req, gd_req, al, ash, gside in filt:
        fm = ((rsi_a >= rsi_r[0]) & (rsi_a <= rsi_r[1]) & (adx_a >= adx_r[0]) &
              (adx_a <= adx_r[1]) & (vol_a >= vol))
        if not al: fm &= is_short
        if not ash: fm &= ~is_short
        if cvd_req: fm &= np.where(is_short, cvd_a < 0, cvd_a > 0)
        if tr_req: fm &= tr_a
        if gd_req:
            fm &= gd_a if gside == "both" else (gd_a | (side_a != gside))
        if np.count_nonzero(fm) < BT_MIN_IS_TRADES + BT_MIN_OOS_TRADES: continue
        for (sa, tp, hc), R in sim.items():
            valid = fm & np.isfinite(R)
            for msp in msps:
                m = valid & (rp[sa] >= msp - 1e-9) & (rp[sa] <= 8.0)
                mi, mo = m & is_a, m & oos_a
                if np.count_nonzero(mi) < BT_MIN_IS_TRADES: continue
                if np.count_nonzero(mo) < BT_MIN_OOS_TRADES: continue
                IS, OOS = metrics_from(R[mi]), metrics_from(R[mo])
                if IS["pf"] < BT_MIN_PF or OOS["pf"] < BT_MIN_PF: continue
                if IS["exp"] <= 0 or OOS["exp"] <= 0: continue
                ALL = metrics_from(R[m])
                results.append({"robust": round(min(IS["exp"], OOS["exp"]) * math.log1p(ALL["trades"]), 4),
                    "params": {"rsi": list(rsi_r), "adx": list(adx_r), "vol": vol, "cvd": cvd_req,
                               "trend15": tr_req, "guards": gd_req, "guards_side": gside,
                               "allow_long": al, "allow_short": ash, "stop_atr": sa, "tp_rr": tp,
                               "hold_candles": hc, "min_stop_pct": msp},
                    "is": IS, "oos": OOS, "all": ALL,
                    "sides": {"long": metrics_from(R[m & ~is_short]),
                              "short": metrics_from(R[m & is_short])},
                    "sides_oos": {"long": metrics_from(R[mo & ~is_short]),
                                  "short": metrics_from(R[mo & is_short])}})
    if not results:
        print("\n❌ Ни одна комбинация не прошла IS/OOS-порог. Увеличьте --days/--pairs."); return None
    results.sort(key=lambda x: x["robust"], reverse=True)

    print("\n" + "=" * 84); print("🏆 ТОП-10 (ранг по устойчивости IS/OOS)"); print("=" * 84)
    for i, r in enumerate(results[:10], 1):
        p = r["params"]
        print(f"\n#{i} robust={r['robust']:.3f} | стоп {p['stop_atr']}ATR · тейк {p['tp_rr']}R · "
              f"холд {p['hold_candles']} · minStop {p['min_stop_pct']}%")
        print(f"    RSI{p['rsi']} ADX{p['adx']} Vol{p['vol']} CVD{p['cvd']} Trend{p['trend15']} "
              f"Guards{p['guards']}/{p['guards_side']} LONG={p['allow_long']} SHORT={p['allow_short']}")
        print("    IS :", _fmt_m(r["is"])); print("    OOS:", _fmt_m(r["oos"]))
        print("    L  :", _fmt_m(r["sides"]["long"])); print("    S  :", _fmt_m(r["sides"]["short"]))
        print("    L_oos:", _fmt_m(r["sides_oos"]["long"])); print("    S_oos:", _fmt_m(r["sides_oos"]["short"]))

    best = results[0]; P = dict(base); P.update(best["params"])
    metrics = {"is": best["is"], "oos": best["oos"], "all": best["all"], "sides": best["sides"],
               "sides_oos": best.get("sides_oos"), "pairs": len(pairs), "days": round((ts_max - ts_min) / 86_400_000, 1), "setups": n,
               "note": "spot universe by current turnover (survivorship); intra-bar adverse-first"}
    if baseline_path and os.path.exists(baseline_path):
        _, _, b_oos = evaluate_single(load_params(baseline_path), setups, split_ts)
        metrics["baseline_oos"] = b_oos
        print("\n📌 Действующий чемпион на том же OOS:", _fmt_m(b_oos))
    save_params(P, metrics, params_path)
    _wj(BT_RESULTS_FILE, results[:50])
    print(f"\n✅ Записано: {params_path}\n⏱ {time.time()-t0:.0f} сек")
    return P

# ============================================================================
# ====================  ЧАСТЬ 2: LIVE SCAN + AUTO SUPERVISOR  ================
# ============================================================================

MAX_OPEN_POSITIONS   = 5
MAX_PER_SIDE         = 3
MAX_TRADES_PER_HOUR  = 4
MAX_TRADES_PER_30MIN = 1
ENTRY_COOLDOWN_S     = 3600
PAIR_LOSS_COOLDOWN_S = 86400
BE_EXIT_COOLDOWN_S   = 4 * 3600
ENTRY_TOLERANCE_PCT  = 0.30
ARM_TTL_S            = 1800
NOTIFY_ARMED         = True
ARMED_NOTIFY_MAX_10M = 6
CB_CONSEC_LOSSES, CB_DAILY_LOSS_PCT, CB_PAUSE_S = 3, -2.0, 12 * 3600

STATUS_INTERVAL_S, MANAGE_SLEEP_S, RESYNC_INTERVAL_S = 7200, 5, 1800
WS_KLINE_BUFFER, SEED_BARS, WS_TICKER_MAX = 260, 220, 60
WS_SUB_CHUNK, WS_SUB_PAUSE, WS_SILENCE_TIMEOUT = 10, 0.15, 150
TG_MSG_LIMIT, TG_MIN_INTERVAL = 3900, 1.1
RT_ENTRY_ENABLED, RT_SHORTLIST_MAX, RT_PERIOD_S = False, 25, 15
CONSOL_ENABLED, CONSOL_DAYS = True, 20
CONSOL_MIN_PCT, CONSOL_MAX_PCT, CONSOL_TOP = 1.5, 25.0, 120

P = dict(DEFAULTS)
state, cb = {}, {"consec": 0, "day_pnl": 0.0, "day": "", "paused_until": 0.0}
subscribers = set()
PAIRS, OHLC, LAST_PROCESSED, CURRENT_PRICE = [], {}, {}, {}
LAST_ANALYSIS, LAST_RSI, ARMED, CANDIDATES, CONSOLIDATIONS = {}, {}, {}, [], []
trade_times, entry_30, ARM_NOTIFS = [], [], deque()
BREADTH_STATE = {"blocked": False, "reason": "init", "ok": True}
BTC_STATE = {"ts": 0.0, "ok": True, "reason": "init"}
WS_KLINE_APP = WS_TICKER_APP = None
WS_KLINE_CONNECTED, WS_TICKERS_CONNECTED = threading.Event(), threading.Event()
WS_TICKER_PAIRS = set()
LAST_WS_KLINE_TS = LAST_WS_TICKER_TS = LAST_SAVE_TS = 0.0
STOP_EVENT = threading.Event()
SIG_QUEUE, TG_QUEUE = queue.Queue(), queue.Queue()
TG_WORKER_ON = False

state_lock, cb_lock, sub_lock, file_lock = (threading.RLock() for _ in range(4))
pairs_lock, ohlc_lock, price_lock = (threading.RLock() for _ in range(3))
armed_lock, an_lock, ws_lock, ws_ts_lock = (threading.RLock() for _ in range(4))
tt_lock, scan_lock, breadth_lock, btc_lock = (threading.RLock() for _ in range(4))
ENTRY_LOCK = threading.RLock()
_TG_LOCK = threading.Lock(); _TG_NEXT = [0.0]

def spawn(fn, name):
    def wrapper():
        while not STOP_EVENT.is_set():
            try:
                fn(); return
            except Exception as e:
                logger.exception("thread %s упал: %s", name, e)
                if STOP_EVENT.is_set(): return
                time.sleep(5)
    t = threading.Thread(target=wrapper, name=name, daemon=True); t.start(); return t

# ==================== TELEGRAM ====================
def tv_link(s): return f'<a href="https://www.tradingview.com/chart/?symbol=BYBIT:{s}">📈 {s}</a>'
def esc(t): return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
_TAG_RE = _re.compile(r'<(/?)(a|b|i|u|s|code|pre|blockquote|em|strong)(\s[^<>]*)?>', _re.I)

def _escape_non_tags(text):
    out, pos = [], 0
    for m in _TAG_RE.finditer(text):
        out.append(esc(text[pos:m.start()])); out.append(m.group(0)); pos = m.end()
    out.append(esc(text[pos:])); return "".join(out)

def _strip_tags(t): return _re.sub(r'<[^>]+>', '', t) if t else t

def split_text(text, limit=TG_MSG_LIMIT):
    chunks, cur = [], ""
    for line in text.split("\n"):
        if cur and len(cur) + len(line) + 1 > limit: chunks.append(cur); cur = line
        else: cur = (cur + "\n" + line) if cur else line
    if cur: chunks.append(cur)
    return chunks or [""]

def _post(chat_id, text):
    if not TELEGRAM_BOT_TOKEN: return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for mode in ("HTML", "PLAIN"):
        payload = {"chat_id": chat_id, "disable_web_page_preview": True,
                   "text": _escape_non_tags(text) if mode == "HTML" else _strip_tags(text)}
        if mode == "HTML": payload["parse_mode"] = "HTML"
        for _ in range(2):
            with _TG_LOCK:
                w = _TG_NEXT[0] - time.time()
                if w > 0: time.sleep(min(w, 30))
                _TG_NEXT[0] = time.time() + TG_MIN_INTERVAL
            try:
                j = SESSION.post(url, data=payload, timeout=20).json()
                if j.get("ok"): return True
                d = str(j.get("description", "")).lower()
                if "too many requests" in d:
                    ra = int((j.get("parameters") or {}).get("retry_after", 5))
                    with _TG_LOCK: _TG_NEXT[0] = time.time() + ra + 1
                    time.sleep(min(ra, 30)); continue
                logger.error("Telegram: %s", d)
                if any(k in d for k in ("blocked", "chat not found", "deactivated", "kicked")):
                    remove_subscriber(int(chat_id)); return False
                break
            except Exception as e:
                logger.warning("TG send: %s", e); break
    return False

def send_telegram(text):
    if not TELEGRAM_BOT_TOKEN: return
    if TG_WORKER_ON: TG_QUEUE.put(text); return
    with sub_lock: targets = list(subscribers)
    if not targets and TELEGRAM_CHAT_ID: targets = [TELEGRAM_CHAT_ID]
    for ch in split_text(text):
        for cid in targets: _post(cid, ch)

def telegram_worker():
    global TG_WORKER_ON
    TG_WORKER_ON = True
    while not STOP_EVENT.is_set():
        try: text = TG_QUEUE.get(timeout=1)
        except queue.Empty: continue
        with sub_lock: targets = list(subscribers)
        if not targets and TELEGRAM_CHAT_ID: targets = [TELEGRAM_CHAT_ID]
        for ch in split_text(text):
            for cid in targets:
                if STOP_EVENT.is_set(): return
                _post(cid, ch)

def load_subscribers():
    global subscribers
    if os.path.exists(SUBS_FILE):
        try: subscribers = set(int(x) for x in _rj(SUBS_FILE).get("ids", []))
        except Exception: pass
    if TELEGRAM_CHAT_ID:
        try: subscribers.add(int(TELEGRAM_CHAT_ID))
        except Exception: pass
    save_subscribers()

def save_subscribers():
    try:
        with sub_lock: data = {"ids": sorted(subscribers)}
        _wj(SUBS_FILE, data)
    except Exception: pass

def add_subscriber(cid):
    with sub_lock:
        if int(cid) in subscribers: return False
        subscribers.add(int(cid))
    save_subscribers(); return True

def remove_subscriber(cid):
    with sub_lock:
        if int(cid) not in subscribers: return False
        subscribers.discard(int(cid))
    save_subscribers(); return True

# ==================== STATE / CB / TRADES ====================
def save_state():
    try:
        with state_lock: data = dict(state)
        _wj(STATE_FILE, data)
    except Exception as e: logger.error("save_state: %s", e)

def load_state():
    global state
    state = _rj(STATE_FILE, {})
    with state_lock:
        for sym, pos in list(state.items()):
            if pos.get("position") != "open": continue
            if float(pos.get("risk", 0)) <= 0 or float(pos.get("atr_ref", 0)) <= 0:
                pos["position"] = "closed"; pos["exit_reason"] = "invalid_state"; continue
            pos.setdefault("side", "short")
            pos.setdefault("lowest", pos.get("entry", 0))
            pos.setdefault("highest", pos.get("entry", 0))
            pos.setdefault("be_moved", False); pos.setdefault("closed", False)

def save_cb():
    try:
        with cb_lock: data = dict(cb)
        _wj(CB_FILE, data)
    except Exception: pass

def load_cb():
    if not os.path.exists(CB_FILE): return
    loaded = _rj(CB_FILE)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if loaded.get("day") != today: loaded.update({"day": today, "day_pnl": 0.0, "consec": 0})
    with cb_lock: cb.update(loaded)

def append_trade(t):
    try:
        with file_lock:
            arr = _rj(TRADES_FILE, [])
            if not isinstance(arr, list): arr = []
            arr.append(t); _wj(TRADES_FILE, arr[-2000:])
    except Exception as e: logger.error("append_trade: %s", e)

def can_enter(sym, side):
    now = time.time()
    with cb_lock:
        if now < float(cb.get("paused_until", 0)): return False
    with state_lock:
        opens = [p for p in state.values() if p.get("position") == "open"]
        if len(opens) >= MAX_OPEN_POSITIONS: return False
        if sum(1 for p in opens if p.get("side") == side) >= MAX_PER_SIDE: return False
        old = state.get(sym, {})
        if old.get("position") == "open": return False
        if now - float(old.get("last_entry_ts", 0)) < ENTRY_COOLDOWN_S: return False
        if now - float(old.get("last_loss_ts", 0)) < PAIR_LOSS_COOLDOWN_S: return False
        if now - float(old.get("last_be_exit_ts", 0)) < BE_EXIT_COOLDOWN_S: return False
    with tt_lock:
        trade_times[:] = [t for t in trade_times if now - t < 3600]
        entry_30[:] = [t for t in entry_30 if now - t < 1800]
        if len(trade_times) >= MAX_TRADES_PER_HOUR: return False
        if len(entry_30) >= MAX_TRADES_PER_30MIN: return False
    return True

# ==================== GUARDS ====================
def buf_to_df(sym):
    with ohlc_lock:
        buf = OHLC.get(sym)
        if not buf or len(buf) < 60: return None
        return pd.DataFrame([{k: b[k] for k in ("start","open","high","low","close","volume")} for b in buf])

def guards_ok():
    now = time.time()
    with btc_lock:
        if now - BTC_STATE["ts"] > 60:
            df = buf_to_df("BTCUSDT"); ok, reason = True, "OK"
            if df is not None and len(df) > 60:
                d = drop_forming(df, TF)
                try:
                    ok = bool(btc_guard_series(d).iloc[-1])
                    c = d["close"]
                    chg = (float(c.iloc[-1]) / float(c.iloc[-25]) - 1) * 100 if len(c) > 25 else 0.0
                    reason = "OK" if ok else f"BTC block {chg:+.1f}%/6h"
                except Exception: pass
            BTC_STATE.update({"ts": now, "ok": ok, "reason": reason})
        btc_ok, btc_reason = BTC_STATE["ok"], BTC_STATE["reason"]
    with an_lock: rsis = [v for v in LAST_RSI.values() if v and math.isfinite(v)]
    with breadth_lock:
        if len(rsis) < BREADTH_MIN_SAMPLES:
            BREADTH_STATE.update({"ok": True, "reason": f"n/a ({len(rsis)})"})
        else:
            med = float(np.median(rsis))
            low = sum(1 for r in rsis if r < 40) / len(rsis) * 100.0
            if BREADTH_STATE["blocked"]:
                if med >= BREADTH_MED_UNBLOCK and low <= BREADTH_LOW_PCT: BREADTH_STATE["blocked"] = False
            elif med < BREADTH_MED_BLOCK or low > BREADTH_LOW_PCT:
                BREADTH_STATE["blocked"] = True
            ok = not BREADTH_STATE["blocked"]
            BREADTH_STATE.update({"ok": ok, "reason": ("OK " if ok else "alt panic ") + f"medRSI={med:.0f}"})
        b_ok, b_reason = BREADTH_STATE["ok"], BREADTH_STATE["reason"]
    return (btc_ok and b_ok), btc_reason, b_reason

# ==================== ВХОД ====================
def on_closed_candle(sym, start):
    if sym in ("BTCUSDT", "ETHUSDT"): return
    df = buf_to_df(sym)
    if df is None: return
    d = prepare(df, P); idx = len(d) - 1
    if int(d["start"].iloc[-1]) != int(start):
        hit = np.where(d["start"].values == int(start))[0]
        if not len(hit): return
        idx = int(hit[-1])
    s = setup_at(d, idx, P)
    with an_lock:
        r = d.iloc[idx]
        if math.isfinite(float(r["rsi"])): LAST_RSI[sym] = float(r["rsi"])
        LAST_ANALYSIS[sym] = {"close": float(r["close"]), "rsi": float(r["rsi"]), "adx": float(r["adx"]),
                              "vol": float(r["vol_ratio"]),
                              "trend": "bull" if r["ema9"] > r["ema21"] else "bear", "ts": time.time()}
    if not s: return
    g_ok, _, _ = guards_ok()
    sig = build_signal(sym, s, P, g_ok=g_ok)
    if not sig: return
    with state_lock:
        if state.get(sym, {}).get("position") == "open": return
    with armed_lock: ARMED[sym] = sig
    logger.info("ARM %s %s entry=%.8g stop=%.8g", sym, sig["side"], sig["entry"], sig["stop"])
    if NOTIFY_ARMED:
        now = time.time()
        while ARM_NOTIFS and now - ARM_NOTIFS[0] > 600: ARM_NOTIFS.popleft()
        if len(ARM_NOTIFS) < ARMED_NOTIFY_MAX_10M:
            ARM_NOTIFS.append(now)
            send_telegram(f"🎯 <b>СЕТАП {sig['side'].upper()} (Sweep)</b>\nПара: {tv_link(sym)}\n"
                          f"Вход: {sig['entry']:.8g} (окно ±{ENTRY_TOLERANCE_PCT}%)\n"
                          f"🛑 {sig['stop']:.8g} ({sig['risk_pct']:.2f}%) · 🎯 {sig['target']:.8g}\n"
                          f"RSI {sig['rsi']:.0f} · ADX {sig['adx']:.0f} · Vol {sig['vol_ratio']:.1f}x · "
                          f"TTL {ARM_TTL_S//60}м")
    update_ticker_subscription()

def signal_worker():
    while not STOP_EVENT.is_set():
        try: sym, start = SIG_QUEUE.get(timeout=1)
        except queue.Empty: continue
        try: on_closed_candle(sym, start)
        except Exception as e: logger.warning("setup %s: %s", sym, e)

def try_fill(sym, price):
    if sym in ("BTCUSDT", "ETHUSDT"): return
    if sym in ("BTCUSDT", "ETHUSDT"): return
    with ENTRY_LOCK:
        now = time.time()
        with armed_lock: sig = ARMED.get(sym)
        if not sig: return
        if now > float(sig["expires"]):
            with armed_lock: ARMED.pop(sym, None)
            return
        e = float(sig["entry"])
        if e <= 0 or abs(price - e) / e * 100.0 > ENTRY_TOLERANCE_PCT: return
        g_ok, _, _ = guards_ok()
        if guard_blocks(sig["side"], P, g_ok): return
        lv = build_levels(sig["side"], price, sig["sweep_level"], sig["atr"], P)
        if not lv or lv["risk_pct"] < P["min_stop_pct"] - 1e-9: return
        if lv["risk_pct"] > 8.0: return
        if not can_enter(sym, sig["side"]): return
        open_position(sym, sig, price, lv)

def open_position(sym, sig, price, lv):
    now = time.time()
    pos = new_position(price, lv["stop"], lv["target"], lv["risk"], sig["atr"], now, sig["side"])
    pos.update({"position": "open", "strategy": "sweep", "symbol": sym,
                "sweep_level": sig["sweep_level"], "risk_pct": lv["risk_pct"], "rr": lv["rr"],
                "entry_time": datetime.now(timezone.utc).isoformat(), "last_entry_ts": now,
                "last_loss_ts": 0.0, "last_be_exit_ts": 0.0, "last_exit_ts": 0.0})
    with state_lock: state[sym] = pos
    with tt_lock: trade_times.append(now); entry_30.append(now)
    with armed_lock: ARMED.pop(sym, None)
    save_state(); update_ticker_subscription()
    sl_pct = -abs(lv['stop'] - price) / price * 100
    tp_pct = abs(lv['target'] - price) / price * 100
    send_telegram(f"{'🔴' if sig['side']=='short' else '🟢'} <b>ВХОД {sig['side'].upper()}</b>\n"
                  f"Пара: {tv_link(sym)}\nЦена: {price:.8g}\n"
                  f"🛑 SL {lv['stop']:.8g} ({sl_pct:+.2f}%)\n"
                  f"🎯 TP {lv['target']:.8g} ({tp_pct:+.2f}%)\n"
                  f"Risk {lv['risk_pct']:.2f}% · RR {lv['rr']:.2f} · издержки {P['fee_pct']:.2f}%\n"
                  f"🔒 BE +{P['be_at_r']}R · трейл {P['trail_atr']}ATR · холд {P['hold_candles']} свечей")
    logger.info("OPEN %s %s %.8g sl=%.8g tp=%.8g", sym, sig["side"], price, lv["stop"], lv["target"])
# ==================== ВЫХОД ====================
REASONS = {"sl": "Stop-Loss", "be": "BE/Trailing", "tp": "Take-Profit", "time": "Time-Stop", "time_max": "Max-Hold", "end": "Data-End"}

def feed_price(sym, price, ts=None, allow_entry=True):
    if not price or price <= 0: return
    ts = ts or time.time()
    need_close, be_msg, has_open = False, None, False
    with state_lock:
        pos = state.get(sym)
        if pos and pos.get("position") == "open":
            has_open = True
            if pos.get("closed"):
                need_close = True
            else:
                was_be, old_stop = bool(pos.get("be_moved")), float(pos.get("stop", 0))
                if advance_position(pos, price, ts, P, check_time=True):
                    need_close = True
                else:
                    state[sym] = pos
                    if pos["be_moved"] and not was_be:
                        e = pos["entry"]
                        pnl = ((e - price) if pos["side"] == "short" else (price - e)) / e * 100
                        be_msg = (e, price, pos["stop"], pnl)
                    elif abs(pos["stop"] - old_stop) > 1e-12:
                        save_state()
    if need_close: finalize_close(sym); return
    if be_msg:
        save_state()
        e, pr, st, pnl = be_msg
        send_telegram(f"🔒 <b>СТОП В БЕЗУБЫТОК</b>\nПара: {tv_link(sym)}\n"
                      f"Вход {e:.8g} → {pr:.8g} ({pnl:+.2f}%)\nНовый стоп: {st:.8g}")
        return
    if not has_open and allow_entry: try_fill(sym, price)

def finalize_close(sym):
    with state_lock:
        pos = state.get(sym)
        if not pos or pos.get("position") != "open" or not pos.get("closed"): return
        entry, exit_p = float(pos["entry"]), float(pos["exit_price"])
        risk = float(pos.get("risk", 0)) or 1e-9
        short = pos["side"] == "short"
        gross_pct = ((entry - exit_p) if short else (exit_p - entry)) / entry * 100.0
        gross_r = ((entry - exit_p) if short else (exit_p - entry)) / risk
        cost_r = (P["fee_pct"] / 100.0 * entry) / risk
        net_pct, net_r = gross_pct - P["fee_pct"], gross_r - cost_r
        reason = REASONS.get(pos.get("exit_reason", ""), pos.get("exit_reason", "?"))
        now = time.time()
        pos["position"] = "closed"; pos["last_exit_ts"] = now
        if pos.get("exit_reason") == "sl": pos["last_loss_ts"] = now
        if pos.get("exit_reason") == "be": pos["last_be_exit_ts"] = now
        state[sym] = pos
        side = pos["side"]
    append_trade({"time": datetime.now(timezone.utc).isoformat(), "symbol": sym, "side": side,
                  "strategy": "sweep", "entry": entry, "exit": exit_p, "reason": reason,
                  "pnl_pct": net_pct, "pnl_gross_pct": gross_pct, "r": net_r, "r_gross": gross_r})
    with cb_lock:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if cb.get("day") != today: cb.update({"day": today, "day_pnl": 0.0, "consec": 0})
        cb["day_pnl"] = float(cb.get("day_pnl", 0)) + net_pct
        cb["consec"] = int(cb.get("consec", 0)) + 1 if net_pct < 0 else 0
        if cb["consec"] >= CB_CONSEC_LOSSES or cb["day_pnl"] <= CB_DAILY_LOSS_PCT:
            cb["paused_until"] = now + CB_PAUSE_S
            logger.warning("CIRCUIT BREAKER consec=%s day=%.2f%%", cb["consec"], cb["day_pnl"])
    save_cb(); save_state(); update_ticker_subscription()
    send_telegram(f"{'🟢' if net_pct > 0 else '🔴'} <b>ВЫХОД {side.upper()} · {esc(reason)}</b>\n"
                  f"Пара: {tv_link(sym)}\n{entry:.8g} → {exit_p:.8g}\n"
                  f"PnL net: <b>{net_pct:+.2f}%</b> · <b>{net_r:+.2f}R</b>\n"
                  f"<i>gross {gross_pct:+.2f}% · издержки {P['fee_pct']:.2f}%</i>")
    logger.info("CLOSE %s %s %s pnl_net=%.2f%% r_net=%.2f", sym, side, reason, net_pct, net_r)

# ==================== WEBSOCKET ====================
def touch_ws(kind):
    global LAST_WS_KLINE_TS, LAST_WS_TICKER_TS
    with ws_ts_lock:
        if kind == "kline": LAST_WS_KLINE_TS = time.time()
        else: LAST_WS_TICKER_TS = time.time()

def ws_ping(ws):
    while not STOP_EVENT.is_set():
        time.sleep(20)
        try: ws.send(json.dumps({"op": "ping"}))
        except Exception: return

def _sub(ws, args, op="subscribe"):
    for i in range(0, len(args), WS_SUB_CHUNK):
        try: ws.send(json.dumps({"op": op, "args": args[i:i + WS_SUB_CHUNK]}))
        except Exception: return
        time.sleep(WS_SUB_PAUSE if op == "subscribe" else 0.05)

def on_kline_open(ws):
    WS_KLINE_CONNECTED.set(); touch_ws("kline")
    with pairs_lock: pairs = list(PAIRS)
    _sub(ws, [f"kline.{TF}.{s}" for s in dict.fromkeys(pairs + ["BTCUSDT"])])
    spawn(lambda: ws_ping(ws), "kline-ping")

def on_kline_message(ws, message):
    touch_ws("kline")
    try: data = json.loads(message)
    except Exception: return
    topic = data.get("topic", "")
    if not topic.startswith("kline."): return
    sym = topic.split(".")[-1]
    for k in data.get("data") or []:
        try:
            item = {"start": int(k["start"]), "open": float(k["open"]), "high": float(k["high"]),
                    "low": float(k["low"]), "close": float(k["close"]), "volume": float(k["volume"])}
            confirm = bool(k.get("confirm", False))
        except Exception: continue
        with ohlc_lock:
            buf = OHLC.get(sym)
            if buf is None: buf = deque(maxlen=WS_KLINE_BUFFER); OHLC[sym] = buf
            if buf and buf[-1]["start"] == item["start"]: buf[-1] = item
            else: buf.append(item)
        with price_lock: CURRENT_PRICE[sym] = item["close"]
        with state_lock: is_open = state.get(sym, {}).get("position") == "open"
        if is_open:
            feed_price(sym, item["high"], allow_entry=False)
            feed_price(sym, item["low"], allow_entry=False)
        feed_price(sym, item["close"])
        if confirm and LAST_PROCESSED.get(sym) != item["start"]:
            LAST_PROCESSED[sym] = item["start"]
            SIG_QUEUE.put((sym, item["start"]))

def on_kline_close(ws, *a): WS_KLINE_CONNECTED.clear()
def on_kline_error(ws, e): logger.warning("WS kline: %s", e)

def run_kline_ws():
    global WS_KLINE_APP
    while not STOP_EVENT.is_set():
        with pairs_lock: has = bool(PAIRS)
        if not has or websocket is None: time.sleep(5); continue
        try:
            WS_KLINE_APP = websocket.WebSocketApp(WS_URL, on_open=on_kline_open,
                on_message=on_kline_message, on_error=on_kline_error, on_close=on_kline_close)
            WS_KLINE_APP.run_forever(ping_interval=0)
        except Exception as e: logger.warning("kline ws: %s", e)
        WS_KLINE_CONNECTED.clear(); time.sleep(5)

def desired_ticker_pairs():
    out = []
    with state_lock: out += [s for s, p in state.items() if p.get("position") == "open"]
    with armed_lock: out += list(ARMED.keys())
    with scan_lock: out += [c["symbol"] for c in CANDIDATES[:25]]
    return list(dict.fromkeys([s for s in out if s]))[:WS_TICKER_MAX]

def update_ticker_subscription():
    desired = desired_ticker_pairs()
    with ws_lock:
        cur = set(WS_TICKER_PAIRS)
        new = [s for s in desired if s not in cur]
        gone = [s for s in cur if s not in desired]
        WS_TICKER_PAIRS.clear(); WS_TICKER_PAIRS.update(desired)
        if WS_TICKER_APP and WS_TICKERS_CONNECTED.is_set():
            if gone: _sub(WS_TICKER_APP, [f"tickers.{s}" for s in gone], "unsubscribe")
            if new: _sub(WS_TICKER_APP, [f"tickers.{s}" for s in new])

def on_tickers_open(ws):
    WS_TICKERS_CONNECTED.set(); touch_ws("ticker")
    pairs = desired_ticker_pairs()
    with ws_lock: WS_TICKER_PAIRS.clear(); WS_TICKER_PAIRS.update(pairs)
    _sub(ws, [f"tickers.{s}" for s in pairs])
    spawn(lambda: ws_ping(ws), "ticker-ping")

def on_tickers_message(ws, message):
    touch_ws("ticker")
    try: data = json.loads(message)
    except Exception: return
    topic = data.get("topic", "")
    if not topic.startswith("tickers."): return
    sym = topic.split(".")[-1]
    try: price = float((data.get("data") or {}).get("lastPrice") or 0)
    except Exception: return
    if price <= 0: return
    with price_lock: CURRENT_PRICE[sym] = price
    feed_price(sym, price)

def on_tickers_close(ws, *a): WS_TICKERS_CONNECTED.clear()
def on_tickers_error(ws, e): logger.warning("WS tickers: %s", e)

def run_tickers_ws():
    global WS_TICKER_APP
    while not STOP_EVENT.is_set():
        if websocket is None: time.sleep(10); continue
        try:
            WS_TICKER_APP = websocket.WebSocketApp(WS_URL, on_open=on_tickers_open,
                on_message=on_tickers_message, on_error=on_tickers_error, on_close=on_tickers_close)
            WS_TICKER_APP.run_forever(ping_interval=0)
        except Exception as e: logger.warning("tickers ws: %s", e)
        WS_TICKERS_CONNECTED.clear(); time.sleep(5)

def watchdog_loop():
    while not STOP_EVENT.is_set():
        time.sleep(30); now = time.time()
        with ws_ts_lock:
            ks = now - LAST_WS_KLINE_TS if LAST_WS_KLINE_TS else 9999
            ts = now - LAST_WS_TICKER_TS if LAST_WS_TICKER_TS else 9999
        for silent, app in ((ks, WS_KLINE_APP), (ts, WS_TICKER_APP)):
            if silent > WS_SILENCE_TIMEOUT and app:
                try: app.close()
                except Exception: pass

# ==================== ПРОГРЕВ / РЕСИНК / RT ====================
def seed_bars(symbols=None):
    with pairs_lock: syms = list(symbols or PAIRS)
    syms = list(dict.fromkeys(syms + ["BTCUSDT"])); done = 0
    for s in syms:
        if STOP_EVENT.is_set(): return
        df = fetch_klines(s, TF, SEED_BARS)
        if df is None or len(df) < 60: continue
        with ohlc_lock:
            buf = deque(maxlen=WS_KLINE_BUFFER)
            for r in df.to_dict("records"): buf.append(r)
            OHLC[s] = buf
        with price_lock: CURRENT_PRICE[s] = float(df["close"].iloc[-1])
        done += 1
        if done % 50 == 0: logger.info("seed %d/%d", done, len(syms))
        time.sleep(0.07)
    logger.info("seed готов: %d пар", done)

def resync_loop():
    while not STOP_EVENT.is_set():
        time.sleep(RESYNC_INTERVAL_S)
        try:
            with pairs_lock: syms = list(PAIRS)
            stale = []
            with ohlc_lock:
                for s in syms:
                    buf = OHLC.get(s)
                    if not buf or len(buf) < 80 or now_ms() - buf[-1]["start"] > 3 * CANDLE_MS:
                        stale.append(s)
            if stale: logger.info("resync %d пар", len(stale)); seed_bars(stale)
        except Exception as e: logger.warning("resync: %s", e)

def universe_loop():
    while not STOP_EVENT.is_set():
        time.sleep(UNIVERSE_REFRESH_S)
        try:
            new = get_universe()
            if not new: continue
            with pairs_lock: old = set(PAIRS); PAIRS[:] = new
            added = [s for s in new if s not in old]
            if added:
                seed_bars(added)
                if WS_KLINE_APP and WS_KLINE_CONNECTED.is_set():
                    _sub(WS_KLINE_APP, [f"kline.{TF}.{s}" for s in added])
            logger.info("universe: %d пар (+%d)", len(new), len(added))
            if CONSOL_ENABLED: refresh_consolidations()
        except Exception as e: logger.warning("universe: %s", e)

def realtime_eval_loop():
    while not STOP_EVENT.is_set():
        time.sleep(RT_PERIOD_S)
        try:
            with armed_lock: short = list(ARMED.keys())
            with state_lock: short += [s for s, p in state.items() if p.get("position") == "open"]
            with scan_lock: short += [c["symbol"] for c in CANDIDATES[:RT_SHORTLIST_MAX]]
            for sym in list(dict.fromkeys(short))[:RT_SHORTLIST_MAX]:
                try:
                    with price_lock: pr = CURRENT_PRICE.get(sym)
                    if pr: feed_price(sym, pr)
                    if not RT_ENTRY_ENABLED: continue
                    df = buf_to_df(sym)
                    if df is None: continue
                    d = prepare(df, P); idx = len(d) - 1
                    if int(d["start"].iloc[idx]) + CANDLE_MS > now_ms(): idx -= 1
                    s = setup_at(d, idx, P)
                    if not s: continue
                    g, _, _ = guards_ok()
                    sig = build_signal(sym, s, P, g_ok=g)
                    if sig:
                        with armed_lock: ARMED.setdefault(sym, sig)
                except Exception as e: logger.warning("rt %s: %s", sym, e)
        except Exception as e: logger.warning("rt loop: %s", e)

def refresh_consolidations():
    global CONSOLIDATIONS
    with pairs_lock: syms = list(PAIRS)[:CONSOL_TOP]
    out = []
    for s in syms:
        if STOP_EVENT.is_set(): return
        try:
            df = fetch_klines(s, "D", CONSOL_DAYS + 15)
            if df is None or len(df) < CONSOL_DAYS + 2: continue
            dd = drop_forming(df, "D"); d = dd.tail(CONSOL_DAYS)
            hi, lo, cl = float(d["high"].max()), float(d["low"].min()), float(d["close"].iloc[-1])
            if lo <= 0 or cl <= 0 or hi <= lo: continue
            rp = (hi - lo) / lo * 100.0
            if not (CONSOL_MIN_PCT <= rp <= CONSOL_MAX_PCT): continue
            av = float(adx(dd).iloc[-1])
            with price_lock: cur = CURRENT_PRICE.get(s, cl)
            out.append({"symbol": s, "upper": hi, "range_pct": rp,
                        "adx": av if math.isfinite(av) else 0.0, "price": cur,
                        "dist_pct": (hi - cur) / cur * 100.0 if cur > 0 else 999})
        except Exception: continue
        time.sleep(0.06)
    out.sort(key=lambda x: x["dist_pct"])
    with scan_lock: CONSOLIDATIONS = out[:30]

# ==================== СТАТУС ====================
def build_candidates():
    global CANDIDATES
    with armed_lock: armed = set(ARMED.keys())
    with an_lock: items = list(LAST_ANALYSIS.items())
    rows = []
    for s, a in items:
        if time.time() - a["ts"] > 3 * CANDLE_SEC: continue
        rows.append({"symbol": s, "price": a["close"], "rsi": a["rsi"], "adx": a["adx"],
                     "vol": a["vol"], "trend": a.get("trend", "bear"), "armed": s in armed})
    rows.sort(key=lambda x: (not x["armed"], -x["vol"]))
    with scan_lock: CANDIDATES = rows[:30]
    return rows[:10]

def send_status():
    now = time.time()
    with state_lock: opens = [(s, dict(p)) for s, p in state.items() if p.get("position") == "open"]
    with cb_lock:
        pu = float(cb.get("paused_until", 0)); paused = now < pu
        pmin = max(0, int((pu - now) / 60)); day = float(cb.get("day_pnl", 0)); cons = int(cb.get("consec", 0))
    _, btc_r, br_r = guards_ok()
    with armed_lock: ac = len(ARMED)
    with ws_lock: tc = len(WS_TICKER_PAIRS)
    with pairs_lock: pc = len(PAIRS)
    with ohlc_lock: warm = sum(1 for b in OHLC.values() if len(b) >= 80)
    cands = build_candidates()
    with scan_lock: cl = list(CONSOLIDATIONS)
    nl = sum(1 for _, p in opens if p["side"] == "long"); ns = len(opens) - nl
    L = [f"📡 <b>СТАТУС v25 DUAL+AUTO</b> | <i>{datetime.now(timezone.utc):%d.%m.%Y %H:%M} UTC</i>",
         "━━━━━━━━━━━━━━━━━━━━━",
         f"🔹 Пар: <b>{pc}</b> · буфер: <b>{warm}</b> · WS tickers: <b>{tc}/{WS_TICKER_MAX}</b>",
         f"🔹 BTC: <b>{esc(btc_r)}</b> · Breadth: <b>{esc(br_r)}</b>",
         f"🔹 CB: <b>{'⏸ ' + str(pmin) + 'м' if paused else 'OK'}</b> · сегодня net {day:+.2f}% · серия {cons}",
         f"🔹 Позиций: <b>{len(opens)}/{MAX_OPEN_POSITIONS}</b> (🔺{nl} / 🔻{ns}) · armed: <b>{ac}</b>",
         f"🔹 Стороны: LONG <b>{P['allow_long']}</b> · SHORT <b>{P['allow_short']}</b> · guards→{P['guards_side']}",
         f"🔹 {esc(P.get('_source','?'))}: стоп {P['stop_atr']}ATR · тейк {P['tp_rr']}R · холд {P['hold_candles']}",
         "━━━━━━━━━━━━━━━━━━━━━"]
    if opens:
        L.append("💰 <b>ПОЗИЦИИ</b>")
        for s, p in opens:
            e = float(p["entry"]); cur = CURRENT_PRICE.get(s, e)
            pnl = ((e - cur) if p["side"] == "short" else (cur - e)) / e * 100 - P["fee_pct"]
            L.append(f"{'🔻' if p['side']=='short' else '🔺'} {tv_link(s)} {e:.6g}→{cur:.6g} · "
                     f"🛑{float(p['stop']):.6g} 🎯{float(p['target']):.6g} · "
                     f"{'🟢' if pnl>0 else '🔴'}{pnl:+.2f}%{' · 🔒BE' if p.get('be_moved') else ''}")
    else: L.append("💰 Позиций нет")
    L += ["", "🔵 <b>КАНДИДАТЫ</b>", "<blockquote expandable>"]
    if cands:
        for i, c in enumerate(cands, 1):
            L.append(f"{'⏳' if c['armed'] else ''}{i}.{tv_link(c['symbol'])} RSI{c['rsi']:.0f} "
                     f"ADX{c['adx']:.0f} V{c['vol']:.1f}x {'📈' if c['trend']=='bull' else '📉'} 💰{c['price']:.6g}")
    else: L.append("— идёт прогрев буферов")
    L += ["</blockquote>", "", "🟡 <b>БОКОВИКИ (20 ДНЕЙ)</b>", "<blockquote expandable>"]
    if cl:
        for i, c in enumerate(cl[:8], 1):
            d = c["dist_pct"]; mark = "🔥" if d <= 1 else ("⚡" if d <= 3 else "")
            L.append(f"{mark}{i}.{tv_link(c['symbol'])} {c['range_pct']:.1f}% ADX{c['adx']:.0f} "
                     f"🚀{c['upper']:.6g} 💰{c['price']:.6g} ({d:.1f}%)")
    else: L.append("— считается")
    L += ["</blockquote>", "", "━━━━━━━━━━━━━━━━━━━━━",
          "🛡 v25: единое ядро с бэктестом · вход по закрытию свечи из WS",
          "/status · /params · /auto · /help · /start · /stop"]
    send_telegram("\n".join(L))

def send_params():
    m = _rj(PARAMS_FILE).get("metrics", {})
    L = ["⚙️ <b>ПАРАМЕТРЫ v25</b>", f"Источник: <i>{esc(P.get('_source','?'))}</i>"]
    for k in DEFAULTS: L.append(f"• {k}: <b>{esc(P[k])}</b>")
    if m:
        L += ["", "📊 <b>БЭКТЕСТ</b>", f"Пар {m.get('pairs')} · {m.get('days')} сут · сетапов {m.get('setups')}"]
        for tag in ("is", "oos", "all"):
            if m.get(tag): L.append(f"{tag.upper()}: {_fmt_m(m[tag])}")
        for sd in ("long", "short"):
            sm = (m.get("sides") or {}).get(sd)
            if sm: L.append(f"{sd.upper()}: {_fmt_m(sm)}")
    send_telegram("\n".join(L))

def send_auto():
    st, cfg = _rj(AUTO_STATE_FILE), _rj(AUTO_CFG_FILE)
    nr = float(st.get("next_retrain_ts", 0))
    L = ["🤖 <b>AUTO-супервизор</b>",
         f"Поколение параметров: <b>{st.get('generation', 0)}</b>",
         f"Следующее переобучение: <b>{max(0, int((nr - time.time())/3600))} ч</b>" if nr else "не запланировано",
         f"Интервал: {cfg.get('retrain_every_h', '?')} ч · история {cfg.get('bt_days','?')} сут · топ-{cfg.get('bt_pairs','?')}",
         f"Гейт: OOS ≥{cfg.get('min_oos_trades','?')} сделок, PF ≥{cfg.get('min_oos_pf','?')}, exp ≥{cfg.get('min_oos_exp','?')}R"]
    exp, n = live_expectancy(float(st.get("applied_ts", 0)), cfg.get("rollback_window", 30))
    if exp is not None: L.append(f"Живая экспектация: <b>{exp:+.3f}R</b> на {n} сделках")
    send_telegram("\n".join(L))

def polling_loop():
    if not TELEGRAM_BOT_TOKEN: return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"; offset = 0
    while not STOP_EVENT.is_set():
        try:
            j = SESSION.get(url, params={"offset": offset, "timeout": 30,
                            "allowed_updates": json.dumps(["message"])}, timeout=40).json()
            if not j.get("ok"): time.sleep(5); continue
            for u in j.get("result", []):
                offset = max(offset, int(u.get("update_id", 0)) + 1)
                msg = u.get("message") or {}
                cid = (msg.get("chat") or {}).get("id"); text = (msg.get("text") or "").strip().lower()
                if not cid or not text: continue
                if text == "/start":
                    send_telegram("🟢 <b>Подписка оформлена</b>\nv25 DUAL+AUTO." if add_subscriber(cid)
                                  else "✅ Вы уже подписаны.")
                elif text == "/stop":
                    send_telegram("🔴 Вы отписаны." if remove_subscriber(cid) else "Вы не подписаны.")
                elif text == "/status": spawn(send_status, "status")
                elif text == "/params": spawn(send_params, "params")
                elif text == "/auto": spawn(send_auto, "autoinfo")
                elif text == "/help":
                    send_telegram("📡 <b>v25 DUAL+AUTO</b>\nSweep High → SHORT, Sweep Low → LONG.\n"
                                  "Вход по закрытию 15m из WS, выход по WS-тикам и high/low свечи.\n"
                                  "PnL считается NET (с издержками).\n"
                                  "Команды: /start /stop /status /params /auto /help")
        except Exception: time.sleep(5)

def manage_loop():
    global LAST_SAVE_TS
    now = time.time(); next_status, next_tick, next_cand = now + 180, now + 30, now + 60
    while not STOP_EVENT.is_set():
        now = time.time()
        try:
            if now >= next_tick: update_ticker_subscription(); next_tick = now + 120
            if now >= next_cand: build_candidates(); next_cand = now + 60
            if now >= next_status: send_status(); next_status = now + STATUS_INTERVAL_S
            with armed_lock:
                for s, sg in list(ARMED.items()):
                    if now > float(sg["expires"]): ARMED.pop(s, None)
            with state_lock: opens = [s for s, p in state.items() if p.get("position") == "open"]
            for s in opens:
                with price_lock: pr = CURRENT_PRICE.get(s)
                if pr: feed_price(s, pr, allow_entry=False)
            if now - LAST_SAVE_TS > 60: save_state(); LAST_SAVE_TS = now
        except Exception as e: logger.exception("manage: %s", e)
        time.sleep(MANAGE_SLEEP_S)

def handle_stop(signum, frame):
    STOP_EVENT.set(); save_state(); save_cb(); raise SystemExit(0)

def run_scan(params_path=PARAMS_FILE):
    global P
    P = load_params(params_path)
    load_state(); load_cb(); load_subscribers()
    logger.info("v25 SCAN | params=%s | LONG=%s SHORT=%s", P.get("_source"), P["allow_long"], P["allow_short"])
    pairs = get_universe()
    if not pairs: raise SystemExit("Не удалось получить вселенную")
    with pairs_lock: PAIRS[:] = pairs
    signal.signal(signal.SIGTERM, handle_stop); signal.signal(signal.SIGINT, handle_stop)
    spawn(telegram_worker, "tg"); spawn(seed_bars, "seed"); spawn(signal_worker, "signals")
    spawn(run_kline_ws, "ws-kline"); spawn(run_tickers_ws, "ws-tickers")
    spawn(watchdog_loop, "watchdog"); spawn(resync_loop, "resync")
    spawn(universe_loop, "universe"); spawn(polling_loop, "polling")
    spawn(realtime_eval_loop, "rt")
    if CONSOL_ENABLED: spawn(refresh_consolidations, "consol")
    send_telegram(f"🟢 <b>Bybit Scanner v25 DUAL запущен</b>\nПар по обороту: <b>{len(pairs)}</b>\n"
                  f"LONG={P['allow_long']} · SHORT={P['allow_short']} · guards→{P['guards_side']}\n"
                  f"Стоп {P['stop_atr']}ATR · тейк {P['tp_rr']}R · холд {P['hold_candles']} свечей\n"
                  f"BE +{P['be_at_r']}R · трейл {P['trail_atr']}ATR · издержки {P['fee_pct']}%\n"
                  f"Параметры: <i>{esc(P.get('_source','?'))}</i>")
    manage_loop()

# ============================================================================
# ====================  AUTO SUPERVISOR  =====================================
# ============================================================================
AUTO_CFG_FILE   = os.path.join(WORK_DIR, "auto_config.json")
AUTO_STATE_FILE = os.path.join(WORK_DIR, "auto_state.json")
PARAMS_HIST_DIR = os.path.join(WORK_DIR, "params_history")
CHALLENGER_FILE = os.path.join(WORK_DIR, "challenger_params.json")
BT_LOG_FILE     = os.path.join(WORK_DIR, "backtest_last.log")
AUTO_LOG_FILE   = os.path.join(WORK_DIR, "sweep_auto.log")
os.makedirs(PARAMS_HIST_DIR, exist_ok=True)

AUTO_DEFAULTS = {
    "retrain_every_h": 72, "bt_days": 180, "bt_pairs": 50,
    "bt_timeout_s": 7200, "bt_no_cache": True,
    "min_oos_trades": 30, "min_oos_pf": 1.20, "min_oos_exp": 0.05, "max_oos_dd_r": 12.0,
    "min_is_pf": 1.15, "min_is_exp": 0.05, "max_degradation": 0.5, "beat_champion_by": 0.02,
    "side_check": True, "min_side_trades": 15, "min_side_exp": -0.05,
    "wait_for_flat": True, "max_flat_wait_s": 3600, "graceful_stop_s": 60,
    "rollback_enabled": True, "rollback_min_trades": 20,
    "rollback_window": 30, "rollback_min_exp": -0.15,
    "require_validated": True,
}

def load_auto_cfg():
    cfg = dict(AUTO_DEFAULTS)
    if os.path.exists(AUTO_CFG_FILE): cfg.update(_rj(AUTO_CFG_FILE))
    else: _wj(AUTO_CFG_FILE, cfg)
    return cfg

def auto_notify(text):
    logger.info(text.replace("\n", " | "))
    try: send_telegram(text)
    except Exception: pass

def open_positions_count():
    return sum(1 for p in _rj(STATE_FILE, {}).values() if p.get("position") == "open")

def gate_result(ch, champ_metrics, cfg):
    m = ch.get("metrics", {}); IS, OOS = m.get("is"), m.get("oos")
    if not IS or not OOS: return False, "нет IS/OOS метрик"
    f = []
    if OOS["trades"] < cfg["min_oos_trades"]: f.append(f"OOS сделок {OOS['trades']}<{cfg['min_oos_trades']}")
    if OOS["pf"] < cfg["min_oos_pf"]: f.append(f"OOS PF {OOS['pf']}<{cfg['min_oos_pf']}")
    if OOS["exp"] < cfg["min_oos_exp"]: f.append(f"OOS exp {OOS['exp']}<{cfg['min_oos_exp']}")
    if OOS["dd_r"] > cfg["max_oos_dd_r"]: f.append(f"OOS DD {OOS['dd_r']}>{cfg['max_oos_dd_r']}")
    if IS["pf"] < cfg["min_is_pf"]: f.append(f"IS PF {IS['pf']}<{cfg['min_is_pf']}")
    if IS["exp"] < cfg["min_is_exp"]: f.append(f"IS exp {IS['exp']}<{cfg['min_is_exp']}")
    if IS["exp"] > 0 and OOS["exp"] < cfg["max_degradation"] * IS["exp"]:
        f.append(f"деградация {IS['exp']}→{OOS['exp']}")
    base = m.get("baseline_oos") or (champ_metrics or {}).get("oos")
    if base and OOS["exp"] < base["exp"] + cfg["beat_champion_by"]:
        f.append(f"не побил чемпиона {OOS['exp']} vs {base['exp']}+{cfg['beat_champion_by']}")
    if cfg.get("side_check"):
        p = ch.get("params", {})
        for sd, key in (("long", "allow_long"), ("short", "allow_short")):
            if p.get(key):
                sm = (m.get("sides_oos") or m.get("sides") or {}).get(sd)
                if sm and sm["trades"] >= cfg["min_side_trades"] and sm["exp"] < cfg["min_side_exp"]:
                    f.append(f"{sd} убыточен: {sm['trades']} сделок exp {sm['exp']}")
    rep = f"IS {_fmt_m(IS)}\nOOS {_fmt_m(OOS)}" + (f"\nЧемпион OOS {_fmt_m(base)}" if base else "")
    return (not f), rep + ("\n❌ " + "; ".join(f) if f else "\n✅ гейт пройден")

def archive_current_params():
    if not os.path.exists(PARAMS_FILE): return None
    dst = os.path.join(PARAMS_HIST_DIR, f"params_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.json")
    shutil.copy2(PARAMS_FILE, dst); return dst

def apply_challenger():
    arch = archive_current_params()
    shutil.copy2(CHALLENGER_FILE, PARAMS_FILE)
    st = _rj(AUTO_STATE_FILE)
    st.update({"applied_ts": time.time(), "prev_file": arch,
               "generation": int(st.get("generation", 0)) + 1})
    _wj(AUTO_STATE_FILE, st); return arch

def live_expectancy(since_ts, window):
    tr = _rj(TRADES_FILE, [])
    if not isinstance(tr, list): return None, 0
    sel = []
    for t in tr:
        if t.get("r") is None: continue
        try:
            if datetime.fromisoformat(t["time"]).timestamp() >= since_ts: sel.append(t["r"])
        except Exception: continue
    sel = sel[-int(window):]
    return (float(np.mean(sel)), len(sel)) if sel else (None, 0)

def _spawn(mode, extra, log=None):
    cmd = [sys.executable, os.path.abspath(__file__), "--mode", mode] + extra
    if mode == "backtest" and os.name == "posix" and shutil.which("nice"):
        cmd = ["nice", "-n", "10"] + cmd
    p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT if log else None)
    if mode == "backtest" and os.name == "posix":
        try:
            with open(f"/proc/{p.pid}/oom_score_adj", "w") as f: f.write("500")
        except Exception: pass
    return p

def stop_child(proc, cfg):
    if proc is None or proc.poll() is not None: return
    if cfg["wait_for_flat"]:
        t0 = time.time()
        while time.time() - t0 < cfg["max_flat_wait_s"] and not STOP_EVENT.is_set():
            n = open_positions_count()
            if n == 0: break
            logger.info("ждём плоско: %d позиций", n); time.sleep(20)
    try:
        proc.terminate(); proc.wait(timeout=cfg["graceful_stop_s"])
    except Exception:
        try: proc.kill(); proc.wait(timeout=15)
        except Exception: pass
def _next_retrain_ts(now_ts):
    dt = datetime.fromtimestamp(now_ts, timezone.utc)
    candidates = []
    t1 = dt.replace(hour=12, minute=0, second=0, microsecond=0)
    if t1 <= dt:
        t1 += timedelta(days=1)
    candidates.append(t1)
    if dt.weekday() == 6 and dt.hour < 22:
        t2 = dt.replace(hour=22, minute=0, second=0, microsecond=0)
        candidates.append(t2)
    elif dt.weekday() < 6:
        days_until_sunday = 6 - dt.weekday()
        t2 = (dt + timedelta(days=days_until_sunday)).replace(hour=22, minute=0, second=0, microsecond=0)
        candidates.append(t2)
    return min(candidates).timestamp()


def run_auto():
    global TG_WORKER_ON
    setup_logging(logfile=AUTO_LOG_FILE)
    load_subscribers(); TG_WORKER_ON = True
    threading.Thread(target=telegram_worker, daemon=True).start()
    cfg = load_auto_cfg(); st = _rj(AUTO_STATE_FILE)
    child, bt_proc, bt_log, fails = None, None, None, 0
    last_rb = 0.0
            
    next_retrain = float(st.get("next_retrain_ts", 0)) or _next_retrain_ts(time.time())
    st["next_retrain_ts"] = next_retrain; _wj(AUTO_STATE_FILE, st)
    st["next_retrain_ts"] = next_retrain; _wj(AUTO_STATE_FILE, st)

    def _sig(s, f): STOP_EVENT.set()
    signal.signal(signal.SIGTERM, _sig); signal.signal(signal.SIGINT, _sig)
        auto_notify(f"🤖 <b>AUTO-режим запущен</b>\nПереобучение: 12:00 UTC ежедневно + вс 22:00 UTC · "
                f"{cfg['bt_days']} сут · топ-{cfg['bt_pairs']} пар\n"
                f"Гейт: OOS ≥{cfg['min_oos_trades']} сделок, PF ≥{cfg['min_oos_pf']}, exp ≥{cfg['min_oos_exp']}R\n"
                f"Откат при exp < {cfg['rollback_min_exp']}R на {cfg['rollback_window']} сделках\n"
                f"Ожидание валидации до старта: {cfg.get('require_validated')}")
    try:
        while not STOP_EVENT.is_set():
            now = time.time()
            if child is None or child.poll() is not None:
                if child is not None:
                    auto_notify(f"⚠️ Сканер завершился (code={child.returncode}), перезапуск")
                    time.sleep([5, 15, 60, 300][min(fails, 3)]); fails += 1
                if os.path.exists(PARAMS_FILE) or not cfg.get("require_validated", True):
                    child = _spawn("scan", ["--params", PARAMS_FILE])
                    logger.info("scan pid=%s", child.pid)

            if bt_proc is None and now >= next_retrain:
                auto_notify("🧪 Запускаю бэктест-челленджер…")
                try:
                    if os.path.exists(CHALLENGER_FILE): os.remove(CHALLENGER_FILE)
                except Exception: pass
                bt_log = open(BT_LOG_FILE, "w", encoding="utf-8")
                extra = ["--days", str(cfg["bt_days"]), "--pairs", str(cfg["bt_pairs"]),
                         "--params", CHALLENGER_FILE, "--baseline", PARAMS_FILE]
                if cfg["bt_no_cache"]: extra.append("--no-cache")
                bt_proc = _spawn("backtest", extra, bt_log); bt_started = now

            if bt_proc is not None:
                if now - bt_started > cfg["bt_timeout_s"]:
                    try: bt_proc.kill()
                    except Exception: pass
                    auto_notify("❌ Бэктест превысил таймаут — убит. Параметры не меняю.")
                if bt_proc.poll() is not None:
                    rc = bt_proc.returncode; bt_proc = None
                    try: bt_log.close()
                    except Exception: pass
                    next_retrain = _next_retrain_ts(time.time())
                    st = _rj(AUTO_STATE_FILE); st["next_retrain_ts"] = next_retrain
                    st["last_retrain_ts"] = time.time(); _wj(AUTO_STATE_FILE, st)
                    ch = _rj(CHALLENGER_FILE)
                    if rc != 0:
                        auto_notify(f"❌ Бэктест упал (code={rc}). См. backtest_last.log")
                    elif not ch:
                        auto_notify("🛡 Бэктест прошёл, но ни одна комбинация не прошла IS/OOS-пороги. Параметры не меняю.")
                    else:
                        ok, rep = gate_result(ch, _rj(PARAMS_FILE).get("metrics"), cfg)
                        auto_notify(("🏆 <b>Челленджер принят</b>\n" if ok else "🛡 <b>Челленджер отклонён</b>\n") + esc(rep))
                        if ok:
                            apply_challenger()
                            auto_notify("♻️ Применяю параметры, жду закрытия позиций и перезапускаю сканер…")
                            stop_child(child, cfg)
                            child = _spawn("scan", ["--params", PARAMS_FILE]); fails = 0
                            auto_notify(f"✅ <b>Сканер перезапущен</b> · поколение {_rj(AUTO_STATE_FILE).get('generation')}")

            if cfg["rollback_enabled"] and now - last_rb > 900:
                last_rb = now
                stt = _rj(AUTO_STATE_FILE)
                exp, n = live_expectancy(float(stt.get("applied_ts", 0)), cfg["rollback_window"])
                if exp is not None and n >= cfg["rollback_min_trades"] and exp < cfg["rollback_min_exp"]:
                    prev = stt.get("prev_file")
                    if prev and os.path.exists(prev):
                        shutil.copy2(prev, PARAMS_FILE)
                        stt.update({"applied_ts": time.time(), "prev_file": None}); _wj(AUTO_STATE_FILE, stt)
                        auto_notify(f"⏪ <b>ОТКАТ</b>: {n} сделок, exp {exp:+.3f}R. Возврат к прошлым параметрам.")
                        stop_child(child, cfg); child = _spawn("scan", ["--params", PARAMS_FILE])
                        next_retrain = _next_retrain_ts(time.time())
                        stt["next_retrain_ts"] = next_retrain; _wj(AUTO_STATE_FILE, stt)
                    else:
                        last_spam = float(stt.get("last_spam_ts", 0))
                        if time.time() - last_spam > 86400:
                            auto_notify(f"⚠️ Экспектация {exp:+.3f}R на {n} сделках, но откатывать некуда.")
                            stt["last_spam_ts"] = time.time()
                            _wj(AUTO_STATE_FILE, stt)
            time.sleep(5)
    finally:
        STOP_EVENT.set(); stop_child(child, cfg)
        if bt_proc is not None:
            try: bt_proc.kill()
            except Exception: pass
        auto_notify("🛑 AUTO-супервизор остановлен.")

# ==================== ДИСПЕТЧЕР ====================
def main():
    ap = argparse.ArgumentParser(description="Bybit Sweep v25 — DUAL backtest / live scan / auto")
    ap.add_argument("--mode", choices=["scan", "backtest", "auto"], default="scan")
    ap.add_argument("--days", type=int, default=BT_DAYS)
    ap.add_argument("--pairs", type=int, default=BT_TOP_N)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--params", default=PARAMS_FILE)
    ap.add_argument("--baseline", default=None)
    ap.add_argument("--log-level", default="INFO")
    a = ap.parse_args()
    setup_logging(getattr(logging, a.log_level.upper(), logging.INFO))
    if a.mode == "backtest":
        run_backtest(days=a.days, top_n=a.pairs, use_cache=not a.no_cache, quick=a.quick,
                     params_path=a.params, baseline_path=a.baseline)
    elif a.mode == "auto":
        run_auto()
    else:
        run_scan(a.params)

if __name__ == "__main__":
    main()

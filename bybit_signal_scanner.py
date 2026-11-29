#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
BYBIT SWEEP SCANNER v23  —  ЕДИНЫЙ ФАЙЛ, ДВА РЕЖИМА
    python bybit_sweep_v23.py --mode backtest --days 180 --pairs 60
    python bybit_sweep_v23.py --mode scan
Одна копия логики: сетап, уровни и движок сопровождения позиции
используются И бэктестером, И живым ботом. Разойтись нечему.
"""
import os, sys, json, time, math, logging, logging.handlers, threading, signal, argparse
import itertools
from collections import deque
from datetime import datetime, timezone
import requests
import pandas as pd
import numpy as np

WORK_DIR   = os.path.dirname(os.path.abspath(__file__))
PARAMS_FILE= os.path.join(WORK_DIR, "best_params.json")
CACHE_DIR  = os.path.join(WORK_DIR, "hist_cache")
LOG_FILE   = os.path.join(WORK_DIR, "sweep_v23.log")
STATE_FILE = os.path.join(WORK_DIR, "state_v23.json")
TRADES_FILE= os.path.join(WORK_DIR, "trades_v23.json")
CB_FILE    = os.path.join(WORK_DIR, "cb_v23.json")
SUBS_FILE  = os.path.join(WORK_DIR, "subscribers_v23.json")
PAIRS_FILE = os.path.join(WORK_DIR, "pairs_extra.txt")
os.makedirs(CACHE_DIR, exist_ok=True)

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.environ.get("TELEGRAM_CHAT_ID", "")

BASE_URL = "https://api.bybit.com"
WS_URL   = "wss://stream.bybit.com/v5/public/spot"
SESSION  = requests.Session()

TF          = "15"
CANDLE_SEC  = 900
CANDLE_MS   = CANDLE_SEC * 1000
INTERVAL_MS = {"15": 900_000, "60": 3_600_000, "240": 14_400_000, "D": 86_400_000}

# ==================== ВСЕЛЕННАЯ (топ по объёму) ====================
TOP_N              = 400          # сколько пар держит живой сканер
MIN_TURNOVER_USDT  = 300_000      # порог суточного оборота
MIN_PRICE          = 0.00001
UNIVERSE_REFRESH_S = 6 * 3600

STABLE_BASES = {
    "EUR","GBP","JPY","AUD","CAD","CHF","TRY","BRL","MXN","INR","SGD","HKD","ZAR","NZD","NOK","SEK",
    "USDC","DAI","TUSD","FDUSD","PYUSD","USDD","USDE","USDS","RLUSD","USDX","USD1","GUSD","BUSD","USDP",
    "USTC","USDY","SUSD","LUSD","FRAX","WUSD","XUSD","DUSD","AUSD","USDF","USD0","EURT","EURS","EURI",
    "USDR","USDTB","EURQ","EUROP","FRNT","BRL1","XAUT","PAXG","BTC","ETH",
}

# ==================== ПАРАМЕТРЫ СТРАТЕГИИ (единый источник) ====================
DEFAULTS = {
    # --- геометрия сетапа ---
    "accum_lookback":  20,     # длина диапазона накопления
    "accum_range_atr": 4.0,    # диапазон не шире N*ATR
    "sweep_lookback":  10,     # окно поиска прокола (диапазон считается ДО него)
    "sweep_pen_atr":   0.3,    # минимальный прокол выше границы, в ATR
    # --- фильтры входа ---
    "rsi":      [40, 80],      # RSI 15m
    "adx":      [10, 60],      # ADX 15m  (ВНИМАНИЕ: 15m, как в бэктесте, не 4h)
    "vol":      1.1,           # объём свечи / SMA20
    "cvd":      False,         # требовать CVD < 0
    "trend15":  True,          # требовать EMA9 < EMA21 на 15m
    "guards":   True,          # BTC-фильтр + breadth (моделируются и в бэктесте)
    # --- риск / сопровождение ---
    "stop_atr":     2.0,       # стоп = sweep_high + N*ATR
    "tp_rr":        1.5,       # тейк = entry - risk*N
    "hold_candles": 40,        # тайм-стоп, свечей 15m
    "min_stop_pct": 0.30,      # мин. дистанция стопа, % (было 1.0 — убивало сигналы)
    "be_at_r":      1.0,       # безубыток при +1R
    "be_offset_r":  0.1,       # стоп после BE на +0.1R
    "trail_atr":    2.5,       # трейлинг за минимумом, в ATR (0 = выключен)
    "fee_pct":      0.24,      # издержки круговые, % от цены (комиссия+проскальзывание)
}

def load_params(path=None):
    p = json.loads(json.dumps(DEFAULTS))
    f = path or PARAMS_FILE
    if os.path.exists(f):
        try:
            with open(f, "r", encoding="utf-8") as fh: data = json.load(fh)
            src = data.get("params", data)
            for k in DEFAULTS:
                if k in src: p[k] = src[k]
            p["_source"] = f
            p["_generated"] = data.get("generated_utc", "?")
        except Exception: p["_source"] = "defaults (bad file)"
    else:
        p["_source"] = "defaults"
    return p

def save_params(P, metrics=None, path=None):
    clean = {k: P[k] for k in DEFAULTS}
    data = {"generated_utc": datetime.now(timezone.utc).isoformat(),
            "params": clean, "metrics": metrics or {}}
    f = path or PARAMS_FILE
    tmp = f + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh: json.dump(data, fh, indent=2, ensure_ascii=False)
    os.replace(tmp, f)
    return f

logger = logging.getLogger("sweep-v23")
def setup_logging(level=logging.INFO):
    if logger.handlers: return
    logger.setLevel(level)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.handlers.RotatingFileHandler(LOG_FILE, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt); logger.addHandler(fh)
    sh = logging.StreamHandler(); sh.setFormatter(fmt); logger.addHandler(sh)

def now_ms(): return int(time.time() * 1000)

# ==================== REST + ДЛИННАЯ ИСТОРИЯ ====================
def api_get(path, params, timeout=15, retries=4):
    url = BASE_URL + path
    for attempt in range(retries):
        try:
            r = SESSION.get(url, params=params, timeout=timeout)
            if r.status_code == 429:
                time.sleep(1.5 * (attempt + 1)); continue
            j = r.json()
            if j.get("retCode") == 0: return j
            time.sleep(0.5)
        except Exception:
            time.sleep(0.8 * (attempt + 1))
    return None

def _rows_to_df(rows):
    out = []
    for x in rows:
        try:
            out.append({"start": int(x[0]), "open": float(x[1]), "high": float(x[2]),
                        "low": float(x[3]), "close": float(x[4]), "volume": float(x[5])})
        except Exception:
            continue
    return out

def fetch_klines(symbol, interval=TF, limit=300, end=None):
    """Один запрос (максимум 1000 свечей). Возврат по возрастанию времени."""
    params = {"category": "spot", "symbol": symbol, "interval": interval,
              "limit": int(min(max(limit, 1), 1000))}
    if end: params["end"] = int(end)
    j = api_get("/v5/market/kline", params)
    if not j: return None
    rows = j.get("result", {}).get("list", [])
    if not rows: return None
    df = pd.DataFrame(_rows_to_df(list(reversed(rows))))
    return df if len(df) else None

def fetch_history(symbol, interval=TF, days=180, use_cache=True, cache_ttl=6*3600):
    """Пагинация назад через end. Тянет days суток истории. Кэш на диск."""
    need = int(days * 86400 / (INTERVAL_MS[interval] / 1000)) + 5
    cf = os.path.join(CACHE_DIR, f"{symbol}_{interval}_{days}.csv")
    if use_cache and os.path.exists(cf) and time.time() - os.path.getmtime(cf) < cache_ttl:
        try:
            df = pd.read_csv(cf)
            if len(df) > 50: return df
        except Exception: pass
    start_bound = now_ms() - days * 86_400_000
    end, chunks, got = None, [], 0
    while got < need:
        params = {"category": "spot", "symbol": symbol, "interval": interval,
                  "limit": 1000, "start": start_bound}
        if end: params["end"] = end
        j = api_get("/v5/market/kline", params)
        if not j: break
        rows = j.get("result", {}).get("list", [])
        if not rows: break
        part = _rows_to_df(rows)
        if not part: break
        chunks.extend(part)
        oldest = min(r["start"] for r in part)
        got += len(part)
        if oldest <= start_bound or len(part) < 2: break
        end = oldest - 1
        time.sleep(0.09)
    if not chunks: return None
    df = pd.DataFrame(chunks).drop_duplicates("start").sort_values("start").reset_index(drop=True)
    df = df.tail(need).reset_index(drop=True)
    try: df.to_csv(cf, index=False)
    except Exception: pass
    return df

def drop_forming(df, interval=TF):
    """Убрать незакрытую последнюю свечу."""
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
        base = s[:-4]
        if base in STABLE_BASES or base.endswith("USD"): continue
        try:
            price = float(it.get("lastPrice", 0))
            turn  = float(it.get("turnover24h", 0) or 0)
        except Exception: continue
        if price >= MIN_PRICE and turn >= min_turnover:
            pairs.append((s, turn))
    pairs.sort(key=lambda x: x[1], reverse=True)
    out = [s for s, _ in pairs[:top_n]]
    if os.path.exists(PAIRS_FILE):
        try:
            extra = [x.strip().upper() for x in open(PAIRS_FILE, encoding="utf-8") if x.strip()]
            for s in extra:
                if s not in out: out.append(s)
        except Exception: pass
    return out

# ==================== ИНДИКАТОРЫ ====================
def ema(s, p): return s.ewm(span=p, adjust=False).mean()

def rsi(s, p=14):
    d = s.diff()
    g = d.where(d > 0, 0.0).rolling(p).mean()
    l = (-d.where(d < 0, 0.0)).rolling(p).mean()
    return 100 - 100 / (1 + g / l.replace(0, np.nan))

def atr(df, p=14):
    tr = pd.concat([df["high"] - df["low"],
                    (df["high"] - df["close"].shift()).abs(),
                    (df["low"]  - df["close"].shift()).abs()], axis=1).max(axis=1)
    return tr.rolling(p).mean()

def adx(df, p=14):
    h, l, c = df["high"], df["low"], df["close"]
    pdm = h.diff().where((h.diff() > -l.diff()) & (h.diff() > 0), 0.0)
    mdm = -l.diff().where((-l.diff() > h.diff()) & (-l.diff() > 0), 0.0)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    a = tr.rolling(p).mean()
    pdi = 100 * pdm.rolling(p).mean() / a.replace(0, np.nan)
    mdi = 100 * mdm.rolling(p).mean() / a.replace(0, np.nan)
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    return dx.rolling(p).mean()

def prepare(df, P):
    """Все признаки считаются ОДИН раз. Толькоbackward-looking, без заглядывания вперёд."""
    d = df.copy()
    d["atr"] = atr(d); d["rsi"] = rsi(d["close"]); d["adx"] = adx(d)
    d["ema9"] = ema(d["close"], 9); d["ema21"] = ema(d["close"], 21)
    vs = d["volume"].rolling(20).mean()
    d["vol_ratio"] = d["volume"] / vs.replace(0, np.nan)
    body = d["close"] - d["open"]; rng = (d["high"] - d["low"]).replace(0, np.nan)
    d["cvd"] = (d["volume"] * (body / rng).fillna(0).clip(-1, 1)).rolling(20).sum()
    k, n = int(P["sweep_lookback"]), int(P["accum_lookback"])
    d["acc_hi"] = d["high"].shift(k).rolling(n).max()   # диапазон ДО окна прокола
    d["acc_lo"] = d["low"].shift(k).rolling(n).min()
    return d

# ==================== СЕТАП (общий для бэктеста и боя) ====================
def setup_at(d, i, P):
    """d — подготовленный DF, i — индекс ЗАКРЫТОЙ сигнальной свечи."""
    if d is None or i < 40 or i >= len(d): return None
    r = d.iloc[i]
    a, hi, lo = float(r["atr"]), float(r["acc_hi"]), float(r["acc_lo"])
    vals = (a, hi, lo, float(r["rsi"]), float(r["adx"]), float(r["vol_ratio"]))
    if not all(math.isfinite(v) for v in vals): return None
    if a <= 0 or hi <= lo: return None
    if (hi - lo) / a > P["accum_range_atr"]: return None
    k = int(P["sweep_lookback"])
    w = d.iloc[i - k + 1: i + 1]
    mh = float(w["high"].max())
    if not (mh > hi + P["sweep_pen_atr"] * a and float(r["close"]) < hi): return None
    return {"i": i, "ts": int(r["start"]), "entry": float(r["close"]),
            "sweep_high": mh, "atr": a, "rsi": float(r["rsi"]), "adx": float(r["adx"]),
            "vol_ratio": float(r["vol_ratio"]), "cvd": float(r["cvd"]),
            "trend15": bool(r["ema9"] < r["ema21"]), "acc_hi": hi, "acc_lo": lo}

def passes_filters(s, P):
    if P["trend15"] and not s["trend15"]: return False
    if not (P["rsi"][0] <= s["rsi"] <= P["rsi"][1]): return False
    if not (P["adx"][0] <= s["adx"] <= P["adx"][1]): return False
    if s["vol_ratio"] < P["vol"]: return False
    if P["cvd"] and s["cvd"] >= 0: return False
    return True

def build_levels(entry, sweep_high, atr_value, P):
    """Единый расчёт стопа/тейка. Никаких float-ловушек."""
    if entry <= 0 or atr_value <= 0 or sweep_high <= 0: return None
    stop = sweep_high + P["stop_atr"] * atr_value
    if stop <= entry: return None
    risk = stop - entry
    return {"stop": float(stop), "target": float(entry - risk * P["tp_rr"]),
            "risk": float(risk), "risk_pct": float(risk / entry * 100.0), "rr": float(P["tp_rr"])}

def build_signal(symbol, s, P, guards_ok=True):
    if not passes_filters(s, P): return None
    if P["guards"] and not guards_ok: return None
    lv = build_levels(s["entry"], s["sweep_high"], s["atr"], P)
    if not lv: return None
    if lv["risk_pct"] < P["min_stop_pct"] - 1e-9: return None
    if lv["rr"] < P["tp_rr"] - 1e-9: return None
    return {"symbol": symbol, "side": "short", "strategy": "sweep",
            "entry": s["entry"], "sweep_high": s["sweep_high"], "atr": s["atr"],
            "score": signal_score(s, P), "parts": signal_parts(s, P),
            "expires": time.time() + 1800, **lv}

def signal_score(s, P):
    sc = 2                                    # Sweep High
    if s["trend15"]: sc += 1
    sc += 1                                   # RSI
    sc += 1                                   # ADX
    sc += 1                                   # Volume
    if s["cvd"] < 0: sc += 1
    return sc

def signal_parts(s, P):
    return [f"Sweep {s['sweep_high']:.6g} +2",
            f"RSI {s['rsi']:.0f} +1", f"ADX15m {s['adx']:.0f} +1",
            f"Vol {s['vol_ratio']:.1f}x +1"] + (["EMA9<21 +1"] if s["trend15"] else [])

# ==================== ДВИЖОК ПОЗИЦИИ (ОДИН для боя и бэктеста) ====================
def new_position(entry, stop, target, risk, atr_ref, entry_ts):
    return {"entry": float(entry), "stop": float(stop), "initial_stop": float(stop),
            "target": float(target), "risk": float(risk), "atr_ref": float(atr_ref),
            "entry_ts": float(entry_ts), "lowest": float(entry), "be_moved": False,
            "closed": False, "exit_price": 0.0, "exit_reason": "", "exit_ts": 0.0}

def _close_pos(pos, price, ts, reason):
    pos["closed"] = True; pos["exit_price"] = float(price)
    pos["exit_reason"] = reason; pos["exit_ts"] = float(ts)
    return pos

def advance_position(pos, price, now_ts, P, check_time=True):
    """Конечный автомат SHORT. Вызывается на каждый тик WS в бою
       и на high/low/close каждой свечи в бэктесте. Логика идентична."""
    if pos.get("closed") or not price or price <= 0: return None
    entry, risk, atr_ref = pos["entry"], pos["risk"], pos["atr_ref"]
    if entry <= 0 or risk <= 0 or atr_ref <= 0: return None
    if price < pos["lowest"]: pos["lowest"] = float(price)
    if check_time and (now_ts - pos["entry_ts"]) >= P["hold_candles"] * CANDLE_SEC:
        return _close_pos(pos, price, now_ts, "time")
    if price >= pos["stop"]:
        return _close_pos(pos, pos["stop"], now_ts, "be" if pos["be_moved"] else "sl")
    if price <= pos["target"]:
        return _close_pos(pos, pos["target"], now_ts, "tp")
    if not pos["be_moved"] and price <= entry - P["be_at_r"] * risk:
        ns = min(pos["stop"], entry - P["be_offset_r"] * risk)
        if ns < pos["stop"]:
            pos["stop"] = ns; pos["be_moved"] = True; pos["be_ts"] = now_ts
    if pos["be_moved"] and P["trail_atr"] > 0:
        ns = pos["lowest"] + P["trail_atr"] * atr_ref
        floor = entry - P["be_offset_r"] * risk
        if ns < pos["stop"]: pos["stop"] = min(ns, floor)
    return None

def simulate_setup(s, future, P):
    """Бэктест одной сделки. Внутри бара сначала adverse (high), потом low, потом close."""
    lv = build_levels(s["entry"], s["sweep_high"], s["atr"], P)
    if not lv: return None
    entry_ts = s["ts"] + CANDLE_SEC                      # вход по закрытию сигнальной свечи
    pos = new_position(s["entry"], lv["stop"], lv["target"], lv["risk"], s["atr"], entry_ts)
    hold = int(P["hold_candles"])
    n = min(hold, len(future))
    for j in range(n):
        c = future[j]; ts = entry_ts + (j + 1) * CANDLE_SEC
        if advance_position(pos, float(c["high"]), ts, P, check_time=False): break
        if advance_position(pos, float(c["low"]),  ts, P, check_time=False): break
        if advance_position(pos, float(c["close"]), ts, P, check_time=True):  break
    if not pos["closed"]:
        if n == 0: return None
        _close_pos(pos, float(future[n - 1]["close"]), entry_ts + n * CANDLE_SEC, "end")
    gross_r = (s["entry"] - pos["exit_price"]) / lv["risk"]
    cost_r  = (P["fee_pct"] / 100.0 * s["entry"]) / lv["risk"]
    return {"r": gross_r - cost_r, "gross_r": gross_r, "reason": pos["exit_reason"],
            "pnl_pct": (s["entry"] - pos["exit_price"]) / s["entry"] * 100.0 - P["fee_pct"],
            "bars": max(1, int((pos["exit_ts"] - entry_ts) / CANDLE_SEC)),
            "risk_pct": lv["risk_pct"], "ts": s["ts"]}
    # ============================================================================
# ====================  ЧАСТЬ 2: РЕЖИМ BACKTEST  =============================
# ============================================================================

BT_TOP_N          = 60          # топ пар по обороту для оптимизации
BT_DAYS           = 180         # глубина истории, суток
BT_MIN_TURNOVER   = 300_000
BT_OOS_FRACTION   = 0.30        # последние 30% истории — OUT-OF-SAMPLE
BT_MIN_IS_TRADES  = 30
BT_MIN_OOS_TRADES = 12
BT_MIN_PF         = 1.05
BT_RESULTS_FILE   = os.path.join(WORK_DIR, "backtest_results_v23.json")

# ---- сетка оптимизации ----
TEST_STOP_ATR      = [1.5, 2.0, 2.5]
TEST_TP_RR         = [1.0, 1.5, 2.0, 2.5]
TEST_HOLD          = [20, 40, 64]
TEST_MIN_STOP_PCT  = [0.0, 0.30, 0.60]
TEST_RSI           = [(30, 80), (40, 80), (30, 90)]
TEST_ADX           = [(10, 60), (15, 55), (20, 60)]
TEST_VOL           = [1.0, 1.1, 1.2]
TEST_CVD           = [False, True]
TEST_TREND15       = [True, False]
TEST_GUARDS        = [False, True]

# ---- защитные оверлеи (те же константы использует живой режим) ----
BTC_DROP_6H_PCT        = -3.5
BTC_ADX_BLOCK          = 50
BREADTH_MED_BLOCK      = 38.0
BREADTH_MED_UNBLOCK    = 42.0
BREADTH_LOW_PCT        = 60.0
BREADTH_MIN_SAMPLES    = 20


def btc_guard_series(df):
    """BTC-фильтр на 15m. Тот же расчёт используется в бою (Часть 3)."""
    c = df["close"]
    chg6 = (c / c.shift(24) - 1.0) * 100.0          # 24 свечи 15m = 6 часов
    e9, e21 = ema(c, 9), ema(c, 21)
    a = adx(df)
    drop_bad = (chg6 <= BTC_DROP_6H_PCT) & chg6.notna()
    trend_bad = (e9 < e21) & (a > BTC_ADX_BLOCK)
    ok = ~(drop_bad | trend_bad.fillna(False))
    return pd.Series(ok.values, index=df["start"].values)


def breadth_guard_series(rsi_map):
    """Медианный RSI альткоинов + доля перепроданных, с гистерезисом как в бою."""
    panel = pd.DataFrame(rsi_map).sort_index()
    med = panel.median(axis=1).values
    cnt = panel.notna().sum(axis=1).values
    with np.errstate(invalid="ignore", divide="ignore"):
        low = (panel < 40).sum(axis=1).values / np.where(cnt > 0, cnt, 1) * 100.0
    ok = np.ones(len(med), dtype=bool)
    blocked = False
    for i in range(len(med)):
        m, l, n = med[i], low[i], cnt[i]
        if n < BREADTH_MIN_SAMPLES or not np.isfinite(m):
            ok[i] = True
            continue
        if blocked:
            if m >= BREADTH_MED_UNBLOCK and l <= BREADTH_LOW_PCT:
                blocked = False
        else:
            if m < BREADTH_MED_BLOCK or l > BREADTH_LOW_PCT:
                blocked = True
        ok[i] = not blocked
    return pd.Series(ok, index=panel.index.values), panel.index.values, med, low


def metrics_from(r):
    r = np.asarray(r, dtype=float)
    r = r[np.isfinite(r)]
    n = int(len(r))
    if n == 0:
        return None
    wins = r[r > 0]
    gp = float(wins.sum())
    gl = float(-r[r <= 0].sum())
    pf = gp / gl if gl > 1e-9 else 99.0
    eq = np.cumsum(r)
    dd = float(np.max(np.maximum.accumulate(eq) - eq)) if n else 0.0
    return {"trades": n, "wr": round(len(wins) / n * 100.0, 1),
            "pnl_r": round(float(r.sum()), 2), "exp": round(float(r.mean()), 4),
            "pf": round(min(pf, 99.0), 3), "dd_r": round(dd, 2)}


def _fmt_m(m):
    if not m:
        return "нет сделок"
    return (f"n={m['trades']:<4d} WR={m['wr']:>5.1f}%  PF={m['pf']:>5.2f}  "
            f"exp={m['exp']:+.3f}R  PnL={m['pnl_r']:+7.1f}R  DD={m['dd_r']:.1f}R")


def evaluate_single(P, setups, split_ts):
    """Прогон одной конкретной конфигурации (для базовой линии)."""
    sel = []
    for s in setups:
        if not passes_filters(s, P):
            continue
        if P["guards"] and not s["guard"]:
            continue
        lv = build_levels(s["entry"], s["sweep_high"], s["atr"], P)
        if not lv or lv["risk_pct"] < P["min_stop_pct"] - 1e-9:
            continue
        res = simulate_setup(s, s["future"], P)
        if res:
            sel.append(res)
    if not sel:
        return None, None, None
    r_all = np.array([x["r"] for x in sel])
    ts = np.array([x["ts"] for x in sel])
    return (metrics_from(r_all),
            metrics_from(r_all[ts < split_ts]),
            metrics_from(r_all[ts >= split_ts]))


def run_backtest(days=BT_DAYS, top_n=BT_TOP_N, use_cache=True, quick=False,
                 params_path=PARAMS_FILE):
    t0 = time.time()
    base = load_params(params_path)
    print("=" * 84)
    print(f"🚀 BACKTEST v23 | история {days} сут | топ-{top_n} пар по обороту | OOS={int(BT_OOS_FRACTION*100)}%")
    print("=" * 84)

    stops = [2.0] if quick else TEST_STOP_ATR
    tps   = [1.5] if quick else TEST_TP_RR
    holds = [40]  if quick else TEST_HOLD
    msps  = [0.30] if quick else TEST_MIN_STOP_PCT
    rsis  = [(40, 80)] if quick else TEST_RSI
    adxs  = [(10, 60)] if quick else TEST_ADX
    vols  = [1.1] if quick else TEST_VOL
    cvds  = [False] if quick else TEST_CVD
    trs   = [True] if quick else TEST_TREND15
    gds   = [True] if quick else TEST_GUARDS
    max_hold = max(holds)

    # ---------- 1. ВСЕЛЕННАЯ ПО ОБОРОТУ ----------
    pairs = get_universe(top_n=top_n, min_turnover=BT_MIN_TURNOVER)
    if not pairs:
        print("❌ Не удалось получить вселенную"); return None
    print(f"📋 Вселенная: {len(pairs)} пар (turnover24h ≥ {BT_MIN_TURNOVER:,} USDT)")

    # ---------- 2. ДЛИННАЯ ИСТОРИЯ ----------
    data, rsi_map = {}, {}
    for idx, sym in enumerate(pairs, 1):
        df = fetch_history(sym, TF, days=days, use_cache=use_cache)
        df = drop_forming(df, TF)
        if df is None or len(df) < 500:
            continue
        d = prepare(df, base)
        data[sym] = d
        rsi_map[sym] = pd.Series(d["rsi"].values, index=d["start"].values)
        if idx % 10 == 0 or idx == len(pairs):
            print(f"   [{idx}/{len(pairs)}] загружено пар: {len(data)}  ({time.time()-t0:.0f}s)")
        time.sleep(0.03)
    if not data:
        print("❌ Нет данных"); return None

    df_btc = drop_forming(fetch_history("BTCUSDT", TF, days=days, use_cache=use_cache), TF)
    btc_ok = btc_guard_series(df_btc) if df_btc is not None and len(df_btc) > 50 else pd.Series(dtype=bool)
    br_ok, br_idx, br_med, br_low = breadth_guard_series(rsi_map)
    guard = pd.Series(True, index=br_idx)
    if len(btc_ok):
        guard = guard & btc_ok.reindex(br_idx).fillna(True).astype(bool)
    guard = guard & br_ok
    guard_map = dict(zip(guard.index.values, guard.values))

    all_ts = np.concatenate([d["start"].values for d in data.values()])
    ts_min, ts_max = int(all_ts.min()), int(all_ts.max())
    span_days = (ts_max - ts_min) / 86_400_000
    print(f"📅 Покрытие: {datetime.fromtimestamp(ts_min/1000, timezone.utc):%Y-%m-%d} → "
          f"{datetime.fromtimestamp(ts_max/1000, timezone.utc):%Y-%m-%d}  ({span_days:.0f} сут)")
    print(f"🛡 Guard-блокировок: {100.0*(1-guard.mean()):.1f}% времени "
          f"(BTC + breadth medRSI<{BREADTH_MED_BLOCK:.0f})")

    # ---------- 3. СЫРЫЕ СЕТАПЫ (ослабленный пре-фильтр) ----------
    lo_rsi, hi_rsi = min(r[0] for r in rsis), max(r[1] for r in rsis)
    lo_adx, hi_adx = min(r[0] for r in adxs), max(r[1] for r in adxs)
    lo_vol = min(vols)
    need_tr, need_cvd = (False not in trs), (False not in cvds)

    setups = []
    for sym, d in data.items():
        n = len(d)
        for i in range(40, n - max_hold - 1):
            s = setup_at(d, i, base)
            if not s:
                continue
            if not (lo_rsi <= s["rsi"] <= hi_rsi and lo_adx <= s["adx"] <= hi_adx):
                continue
            if s["vol_ratio"] < lo_vol:
                continue
            if need_tr and not s["trend15"]:
                continue
            if need_cvd and s["cvd"] >= 0:
                continue
            s["symbol"] = sym
            s["guard"] = bool(guard_map.get(s["ts"], True))
            s["future"] = d.iloc[i + 1: i + 1 + max_hold][["high", "low", "close"]].to_dict("records")
            setups.append(s)
    if not setups:
        print("❌ Сетапов не найдено"); return None
    setups.sort(key=lambda x: x["ts"])
    split_ts = ts_min + int((ts_max - ts_min) * (1.0 - BT_OOS_FRACTION))
    print(f"🎯 Сырых сетапов: {len(setups)} | IS до "
          f"{datetime.fromtimestamp(split_ts/1000, timezone.utc):%Y-%m-%d}, OOS после")

    # ---------- 4. БАЗОВАЯ ЛИНИЯ (текущие параметры) ----------
    b_all, b_is, b_oos = evaluate_single(base, setups, split_ts)
    print("\n📌 БАЗОВАЯ ЛИНИЯ (текущие параметры):")
    print("   ALL:", _fmt_m(b_all)); print("   IS :", _fmt_m(b_is)); print("   OOS:", _fmt_m(b_oos))

    # ---------- 5. СИМУЛЯЦИЯ: один раз на (сетап × риск-набор) ----------
    n = len(setups)
    ts_a  = np.array([s["ts"] for s in setups], dtype=np.int64)
    rsi_a = np.array([s["rsi"] for s in setups])
    adx_a = np.array([s["adx"] for s in setups])
    vol_a = np.array([s["vol_ratio"] for s in setups])
    cvd_a = np.array([s["cvd"] for s in setups])
    tr_a  = np.array([s["trend15"] for s in setups], dtype=bool)
    gd_a  = np.array([s["guard"] for s in setups], dtype=bool)
    is_a, oos_a = ts_a < split_ts, ts_a >= split_ts

    rp = {}
    for sa in stops:
        Psa = dict(base); Psa["stop_atr"] = sa
        arr = np.full(n, np.nan)
        for k, s in enumerate(setups):
            lv = build_levels(s["entry"], s["sweep_high"], s["atr"], Psa)
            if lv:
                arr[k] = lv["risk_pct"]
        rp[sa] = arr

    risk_combos = list(itertools.product(stops, tps, holds))
    print(f"\n⚙️  Симуляций: {n} сетапов × {len(risk_combos)} риск-наборов = {n*len(risk_combos):,}")
    sim = {}
    for ci, (sa, tp, hc) in enumerate(risk_combos, 1):
        P2 = dict(base); P2.update(stop_atr=sa, tp_rr=tp, hold_candles=hc)
        out = np.full(n, np.nan)
        for k, s in enumerate(setups):
            res = simulate_setup(s, s["future"], P2)
            if res:
                out[k] = res["r"]
        sim[(sa, tp, hc)] = out
        if ci % 6 == 0 or ci == len(risk_combos):
            print(f"   симуляция {ci}/{len(risk_combos)}  ({time.time()-t0:.0f}s)")

    # ---------- 6. АГРЕГАЦИЯ ПО ФИЛЬТРАМ (numpy-маски) ----------
    filt_combos = list(itertools.product(rsis, adxs, vols, cvds, trs, gds))
    print(f"🔄 Комбинаций фильтров: {len(filt_combos)} × риск {len(risk_combos)} × min_stop {len(msps)}")
    results = []
    for rsi_r, adx_r, vol, cvd_req, tr_req, gd_req in filt_combos:
        fm = ((rsi_a >= rsi_r[0]) & (rsi_a <= rsi_r[1]) &
              (adx_a >= adx_r[0]) & (adx_a <= adx_r[1]) & (vol_a >= vol))
        if cvd_req: fm &= (cvd_a < 0)
        if tr_req:  fm &= tr_a
        if gd_req:  fm &= gd_a
        if int(fm.sum()) < BT_MIN_IS_TRADES + BT_MIN_OOS_TRADES:
            continue
        for (sa, tp, hc), R in sim.items():
            valid = fm & np.isfinite(R)
            for msp in msps:
                m = valid & (rp[sa] >= msp - 1e-9)
                mi, mo = m & is_a, m & oos_a
                if int(mi.sum()) < BT_MIN_IS_TRADES or int(mo.sum()) < BT_MIN_OOS_TRADES:
                    continue
                IS, OOS = metrics_from(R[mi]), metrics_from(R[mo])
                if not IS or not OOS:
                    continue
                if IS["pf"] < BT_MIN_PF or OOS["pf"] < BT_MIN_PF:
                    continue
                if IS["exp"] <= 0 or OOS["exp"] <= 0:
                    continue
                ALL = metrics_from(R[m])
                robust = min(IS["exp"], OOS["exp"]) * math.log1p(ALL["trades"])
                results.append({
                    "robust": round(robust, 4),
                    "params": {"rsi": list(rsi_r), "adx": list(adx_r), "vol": vol,
                               "cvd": cvd_req, "trend15": tr_req, "guards": gd_req,
                               "stop_atr": sa, "tp_rr": tp, "hold_candles": hc,
                               "min_stop_pct": msp},
                    "is": IS, "oos": OOS, "all": ALL})
    if not results:
        print("\n❌ Ни одна комбинация не прошла IS/OOS-порог. "
            "Смягчите BT_MIN_PF / увеличьте --days / --pairs.")
        return None
    results.sort(key=lambda x: x["robust"], reverse=True)

    # ---------- 7. ОТЧЁТ ----------
    print("\n" + "=" * 84)
    print("🏆 ТОП-10 (ранжирование по устойчивости IS/OOS, а не по голому PF)")
    print("=" * 84)
    for i, r in enumerate(results[:10], 1):
        p = r["params"]
        print(f"\n#{i}  robust={r['robust']:.3f}   "
              f"стоп {p['stop_atr']} ATR | тейк {p['tp_rr']}R | холд {p['hold_candles']} свечей "
              f"| minStop {p['min_stop_pct']}%")
        print(f"     RSI {p['rsi']} | ADX15m {p['adx']} | Vol {p['vol']} | "
              f"CVD {p['cvd']} | Trend15 {p['trend15']} | Guards {p['guards']}")
        print("     IS :", _fmt_m(r["is"]))
        print("     OOS:", _fmt_m(r["oos"]))
        print("     ALL:", _fmt_m(r["all"]))

    best = results[0]
    P = dict(base); P.update(best["params"])
    metrics = {"is": best["is"], "oos": best["oos"], "all": best["all"],
               "pairs": len(data), "days": round(span_days, 1), "setups": n,
               "history_from": datetime.fromtimestamp(ts_min/1000, timezone.utc).isoformat(),
               "history_to": datetime.fromtimestamp(ts_max/1000, timezone.utc).isoformat(),
               "note": "spot universe by current turnover -> survivorship bias; "
                       "intra-bar path assumed adverse-first (high->low->close)"}
    f = save_params(P, metrics, params_path)
    with open(BT_RESULTS_FILE, "w", encoding="utf-8") as fh:
        json.dump(results[:50], fh, indent=2, ensure_ascii=False)

    print("\n" + "=" * 84)
    print(f"✅ Лучшие параметры записаны: {f}")
    print(f"✅ Топ-50 комбинаций: {BT_RESULTS_FILE}")
    print(f"⏱  Заняло {time.time()-t0:.0f} сек")
    print("⚠️  Помните: вселенная строится по СЕГОДНЯШНЕМУ обороту (survivorship bias),")
    print("    внутри свечи путь принят консервативно: сначала high, потом low, потом close.")
    print("=" * 84)
    return P
                     # ============================================================================
# ====================  ЧАСТЬ 3: РЕЖИМ SCAN (LIVE)  ==========================
# ============================================================================
import re as _re
import queue
try:
    import websocket                      # pip install websocket-client
except ImportError:
    websocket = None

# ---- лимиты риска / исполнения ----
MAX_OPEN_POSITIONS   = 5
MAX_TRADES_PER_HOUR  = 4
MAX_TRADES_PER_30MIN = 1
ENTRY_COOLDOWN_S     = 3600
PAIR_LOSS_COOLDOWN_S = 86400
BE_EXIT_COOLDOWN_S   = 4 * 3600
ENTRY_TOLERANCE_PCT  = 0.30      # окно входа вокруг цены сигнала, %
ARM_TTL_S            = 1800
NOTIFY_ARMED         = True
RISK_PER_TRADE_PCT   = 0.75

CB_CONSEC_LOSSES  = 3
CB_DAILY_LOSS_PCT = -2.0
CB_PAUSE_S        = 12 * 3600

STATUS_INTERVAL_S = 7200
MANAGE_SLEEP_S    = 5
RESYNC_INTERVAL_S = 1800
WS_KLINE_BUFFER   = 260
SEED_BARS         = 220
WS_TICKER_MAX     = 60
WS_SUB_CHUNK      = 10
WS_SUB_PAUSE      = 0.15
WS_SILENCE_TIMEOUT= 150
TG_MSG_LIMIT      = 3900

CONSOL_ENABLED, CONSOL_DAYS = True, 20
CONSOL_MIN_PCT, CONSOL_MAX_PCT, CONSOL_TOP = 1.5, 25.0, 120

# ---- состояние ----
P = dict(DEFAULTS)
state, cb = {}, {"consec": 0, "day_pnl": 0.0, "day": "", "paused_until": 0.0}
subscribers = set()
PAIRS, OHLC, LAST_PROCESSED, CURRENT_PRICE = [], {}, {}, {}
LAST_ANALYSIS, LAST_RSI, ARMED, CANDIDATES, CONSOLIDATIONS = {}, {}, {}, [], []
trade_times, entry_30 = [], []
BREADTH_STATE = {"blocked": False, "reason": "init", "ok": True}
BTC_STATE = {"ts": 0.0, "ok": True, "reason": "init"}
WS_KLINE_APP = WS_TICKER_APP = None
WS_KLINE_CONNECTED, WS_TICKERS_CONNECTED = threading.Event(), threading.Event()
WS_TICKER_PAIRS = set()
LAST_WS_KLINE_TS = LAST_WS_TICKER_TS = 0.0
LAST_SAVE_TS = 0.0
STOP_EVENT = threading.Event()
SIG_QUEUE = queue.Queue()

state_lock, cb_lock, sub_lock, file_lock = (threading.RLock() for _ in range(4))
pairs_lock, ohlc_lock, price_lock = (threading.RLock() for _ in range(3))
armed_lock, an_lock, ws_lock, ws_ts_lock = (threading.RLock() for _ in range(4))
tt_lock, scan_lock, breadth_lock, btc_lock = (threading.RLock() for _ in range(4))

# ==================== TELEGRAM ====================
def tv_link(s):
    return f'<a href="https://www.tradingview.com/chart/?symbol=BYBIT:{s}">📈 {s}</a>'

def esc(t):
    return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

_TAG_RE = _re.compile(r'<(/?)(a|b|i|u|s|code|pre|blockquote|em|strong)(\s[^<>]*)?>', _re.I)

def _escape_non_tags(text):
    out, pos = [], 0
    for m in _TAG_RE.finditer(text):
        out.append(esc(text[pos:m.start()])); out.append(m.group(0)); pos = m.end()
    out.append(esc(text[pos:]))
    return "".join(out)

def _strip_tags(t): return _re.sub(r'<[^>]+>', '', t) if t else t

def split_text(text, limit=TG_MSG_LIMIT):
    chunks, cur = [], ""
    for line in text.split("\n"):
        if cur and len(cur) + len(line) + 1 > limit:
            chunks.append(cur); cur = line
        else:
            cur = (cur + "\n" + line) if cur else line
    if cur: chunks.append(cur)
    return chunks or [""]

def _post(chat_id, text):
    if not TELEGRAM_BOT_TOKEN: return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for mode in ("HTML", "PLAIN"):
        payload = {"chat_id": chat_id, "disable_web_page_preview": True,
                   "text": _escape_non_tags(text) if mode == "HTML" else _strip_tags(text)}
        if mode == "HTML": payload["parse_mode"] = "HTML"
        try:
            j = SESSION.post(url, data=payload, timeout=15).json()
            if j.get("ok"): return True
            d = str(j.get("description", "")).lower()
            logger.error("Telegram: %s", d)
            if any(k in d for k in ("blocked", "chat not found", "deactivated", "kicked")):
                remove_subscriber(int(chat_id)); return False
        except Exception as e:
            logger.warning("TG send: %s", e)
    return False

def send_telegram(text):
    if not TELEGRAM_BOT_TOKEN: return
    with sub_lock: targets = list(subscribers)
    if not targets and TELEGRAM_CHAT_ID: targets = [TELEGRAM_CHAT_ID]
    for ch in split_text(text):
        for cid in targets: _post(cid, ch)

def load_subscribers():
    global subscribers
    if os.path.exists(SUBS_FILE):
        try:
            subscribers = set(int(x) for x in json.load(open(SUBS_FILE, encoding="utf-8")).get("ids", []))
        except Exception: pass
    if TELEGRAM_CHAT_ID:
        try: subscribers.add(int(TELEGRAM_CHAT_ID))
        except Exception: pass
    save_subscribers()

def save_subscribers():
    try:
        with sub_lock: data = {"ids": sorted(subscribers)}
        tmp = SUBS_FILE + ".tmp"
        json.dump(data, open(tmp, "w", encoding="utf-8"), indent=2)
        os.replace(tmp, SUBS_FILE)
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

# ==================== STATE / CB ====================
def save_state():
    try:
        with state_lock: data = dict(state)
        tmp = STATE_FILE + ".tmp"
        json.dump(data, open(tmp, "w", encoding="utf-8"), indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception as e: logger.error("save_state: %s", e)

def load_state():
    global state
    if os.path.exists(STATE_FILE):
        try: state = json.load(open(STATE_FILE, encoding="utf-8"))
        except Exception: state = {}
    with state_lock:
        for sym, pos in list(state.items()):
            if pos.get("position") != "open": continue
            if float(pos.get("risk", 0)) <= 0 or float(pos.get("atr_ref", 0)) <= 0:
                pos["position"] = "closed"; pos["exit_reason"] = "invalid_state"
            pos.setdefault("lowest", pos.get("entry", 0))
            pos.setdefault("be_moved", False)
            pos.setdefault("closed", False)

def save_cb():
    try:
        with cb_lock: data = dict(cb)
        tmp = CB_FILE + ".tmp"
        json.dump(data, open(tmp, "w", encoding="utf-8"), indent=2)
        os.replace(tmp, CB_FILE)
    except Exception: pass

def load_cb():
    if not os.path.exists(CB_FILE): return
    try:
        loaded = json.load(open(CB_FILE, encoding="utf-8"))
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if loaded.get("day") != today: loaded.update({"day": today, "day_pnl": 0.0, "consec": 0})
        with cb_lock: cb.update(loaded)
    except Exception: pass

def append_trade(t):
    try:
        with file_lock:
            arr = []
            if os.path.exists(TRADES_FILE):
                try: arr = json.load(open(TRADES_FILE, encoding="utf-8"))
                except Exception: arr = []
            arr.append(t); arr = arr[-2000:]
            tmp = TRADES_FILE + ".tmp"
            json.dump(arr, open(tmp, "w", encoding="utf-8"), indent=2)
            os.replace(tmp, TRADES_FILE)
    except Exception as e: logger.error("append_trade: %s", e)

def can_enter(sym):
    now = time.time()
    with cb_lock:
        if now < float(cb.get("paused_until", 0)): return False
    with state_lock:
        if sum(1 for p in state.values() if p.get("position") == "open") >= MAX_OPEN_POSITIONS: return False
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

# ==================== GUARDS (те же функции, что в бэктесте) ====================
def buf_to_df(sym):
    with ohlc_lock:
        buf = OHLC.get(sym)
        if not buf or len(buf) < 60: return None
        return pd.DataFrame([{k: b[k] for k in ("start","open","high","low","close","volume")} for b in buf])

def guards_ok():
    """BTC + breadth. BTC считается той же btc_guard_series, что и в бэктесте."""
    now = time.time()
    with btc_lock:
        if now - BTC_STATE["ts"] > 60:
            df = buf_to_df("BTCUSDT")
            ok, reason = True, "OK"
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
                if med >= BREADTH_MED_UNBLOCK and low <= BREADTH_LOW_PCT:
                    BREADTH_STATE["blocked"] = False
            else:
                if med < BREADTH_MED_BLOCK or low > BREADTH_LOW_PCT:
                    BREADTH_STATE["blocked"] = True
            ok = not BREADTH_STATE["blocked"]
            BREADTH_STATE.update({"ok": ok, "reason": ("OK " if ok else "alt panic ") + f"medRSI={med:.0f}"})
        b_ok, b_reason = BREADTH_STATE["ok"], BREADTH_STATE["reason"]
    return (btc_ok and b_ok), btc_reason, b_reason

# ==================== ВХОД: ЗАКРЫТИЕ СВЕЧИ ИЗ WS ====================
def on_closed_candle(sym, start):
    df = buf_to_df(sym)
    if df is None: return
    d = prepare(df, P)
    idx = len(d) - 1
    if int(d["start"].iloc[-1]) != int(start):
        hit = np.where(d["start"].values == int(start))[0]
        if not len(hit): return
        idx = int(hit[-1])
    s = setup_at(d, idx, P)
    with an_lock:
        r = d.iloc[idx]
        if math.isfinite(float(r["rsi"])): LAST_RSI[sym] = float(r["rsi"])
        LAST_ANALYSIS[sym] = {"close": float(r["close"]), "rsi": float(r["rsi"]),
                              "adx": float(r["adx"]), "vol": float(r["vol_ratio"]),
                              "trend15": bool(r["ema9"] < r["ema21"]), "ts": time.time()}
    if not s: return
    g_ok, _, _ = guards_ok()
    sig = build_signal(sym, s, P, guards_ok=g_ok)
    if not sig: return
    with state_lock:
        if state.get(sym, {}).get("position") == "open": return
    with armed_lock: ARMED[sym] = sig
    logger.info("ARM %s entry=%.8g stop=%.8g score=%s", sym, sig["entry"], sig["stop"], sig["score"])
    if NOTIFY_ARMED:
        send_telegram(f"🎯 <b>СЕТАП SHORT (Sweep High)</b>\nПара: {tv_link(sym)}\n"
                      f"Вход: {sig['entry']:.8g} (окно ±{ENTRY_TOLERANCE_PCT}%)\n"
                      f"🛑 {sig['stop']:.8g} ({sig['risk_pct']:.2f}%) · 🎯 {sig['target']:.8g}\n"
                      f"Score {sig['score']} · <i>{esc(' / '.join(sig['parts']))}</i>\n"
                      f"⏳ ждём цену входа, TTL {ARM_TTL_S//60} мин")
    update_ticker_subscription()

def signal_worker():
    while not STOP_EVENT.is_set():
        try: sym, start = SIG_QUEUE.get(timeout=1)
        except queue.Empty: continue
        try: on_closed_candle(sym, start)
        except Exception as e: logger.warning("setup %s: %s", sym, e)

def try_fill(sym, price):
    now = time.time()
    with armed_lock: sig = ARMED.get(sym)
    if not sig: return
    if now > float(sig["expires"]):
        with armed_lock: ARMED.pop(sym, None)
        return
    e = float(sig["entry"])
    if e <= 0 or abs(price - e) / e * 100.0 > ENTRY_TOLERANCE_PCT: return
    g_ok, _, _ = guards_ok()
    if P["guards"] and not g_ok: return
    lv = build_levels(price, sig["sweep_high"], sig["atr"], P)
    if not lv or lv["risk_pct"] < P["min_stop_pct"] - 1e-9: return
    if not can_enter(sym): return
    open_position(sym, sig, price, lv)

def open_position(sym, sig, price, lv):
    now = time.time()
    pos = new_position(price, lv["stop"], lv["target"], lv["risk"], sig["atr"], now)
    pos.update({"position": "open", "side": "short", "strategy": "sweep", "symbol": sym,
                "sweep_high": sig["sweep_high"], "score": sig["score"],
                "risk_pct": lv["risk_pct"], "rr": lv["rr"],
                "entry_time": datetime.now(timezone.utc).isoformat(),
                "last_entry_ts": now, "last_loss_ts": 0.0, "last_be_exit_ts": 0.0, "last_exit_ts": 0.0})
    with state_lock: state[sym] = pos
    with tt_lock: trade_times.append(now); entry_30.append(now)
    with armed_lock: ARMED.pop(sym, None)
    save_state(); update_ticker_subscription()
    sl = (lv["stop"] - price) / price * 100
    tp = (lv["target"] - price) / price * 100
    send_telegram(f"🔴 <b>ВХОД ШОРТ (Sweep High)</b>\nПара: {tv_link(sym)}\n"
                  f"Цена: {price:.8g}\n🛑 SL {lv['stop']:.8g} ({sl:+.2f}%)\n"
                  f"🎯 TP {lv['target']:.8g} ({tp:+.2f}%)\n"
                  f"Risk {lv['risk_pct']:.2f}% · RR {lv['rr']:.2f} · Score {sig['score']}\n"
                  f"🔒 BE при +{P['be_at_r']}R · трейлинг {P['trail_atr']} ATR · тайм-стоп {P['hold_candles']} свечей")
    logger.info("OPEN %s %.8g sl=%.8g tp=%.8g", sym, price, lv["stop"], lv["target"])

# ==================== ВЫХОД: ТОТ ЖЕ advance_position ====================
REASONS = {"sl": "Stop-Loss", "be": "BE/Trailing Stop", "tp": "Take-Profit",
           "time": f"Time-Stop", "end": "Data-End"}

def feed_price(sym, price, ts=None):
    if not price or price <= 0: return
    ts = ts or time.time()
    with state_lock:
        pos = state.get(sym)
        if not pos or pos.get("position") != "open":
            try_fill(sym, price); return
        was_be, old_stop = bool(pos.get("be_moved")), float(pos.get("stop", 0))
        res = advance_position(pos, price, ts, P, check_time=True)
        if res:
            finalize_close(sym, pos); return
        if pos["be_moved"] and not was_be:
            save_state()
            pnl = (pos["entry"] - price) / pos["entry"] * 100
            send_telegram(f"🔒 <b>СТОП В БЕЗУБЫТОК</b>\nПара: {tv_link(sym)}\n"
                          f"Вход {pos['entry']:.8g} → {price:.8g} ({pnl:+.2f}%)\n"
                          f"Новый стоп: {pos['stop']:.8g}")
        elif pos["stop"] < old_stop - 1e-12:
            save_state()
        state[sym] = pos
    try_fill(sym, price)

def finalize_close(sym, pos):
    entry, exit_p = float(pos["entry"]), float(pos["exit_price"])
    risk = float(pos.get("risk", 0)) or 1e-9
    pnl_pct = (entry - exit_p) / entry * 100.0
    r_mult = (entry - exit_p) / risk
    reason = REASONS.get(pos.get("exit_reason", ""), pos.get("exit_reason", "?"))
    now = time.time()
    pos["position"] = "closed"; pos["last_exit_ts"] = now
    if pos.get("exit_reason") == "sl": pos["last_loss_ts"] = now
    if pos.get("exit_reason") == "be": pos["last_be_exit_ts"] = now
    state[sym] = pos
    append_trade({"time": datetime.now(timezone.utc).isoformat(), "symbol": sym, "side": "short",
                  "strategy": "sweep", "entry": entry, "exit": exit_p, "reason": reason,
                  "pnl_pct": pnl_pct, "r": r_mult, "score": pos.get("score", 0)})
    with cb_lock:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if cb.get("day") != today: cb.update({"day": today, "day_pnl": 0.0, "consec": 0})
        cb["day_pnl"] = float(cb.get("day_pnl", 0)) + pnl_pct
        if pnl_pct < 0:
            cb["consec"] = int(cb.get("consec", 0)) + 1
        else:
            cb["consec"] = 0
        if cb["consec"] >= CB_CONSEC_LOSSES or cb["day_pnl"] <= CB_DAILY_LOSS_PCT:
            cb["paused_until"] = now + CB_PAUSE_S
            logger.warning("CIRCUIT BREAKER consec=%s day=%.2f%%", cb["consec"], cb["day_pnl"])
    save_cb(); save_state(); update_ticker_subscription()
    icon = "🟢" if pnl_pct > 0 else "🔴"
    send_telegram(f"{icon} <b>ВЫХОД ШОРТ · {esc(reason)}</b>\nПара: {tv_link(sym)}\n"
                  f"{entry:.8g} → {exit_p:.8g}\nPnL: <b>{pnl_pct:+.2f}%</b> · <b>{r_mult:+.2f}R</b>")
    logger.info("CLOSE %s %s %.8g pnl=%.2f%% r=%.2f", sym, reason, exit_p, pnl_pct, r_mult)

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
    syms = list(dict.fromkeys(pairs + ["BTCUSDT"]))
    _sub(ws, [f"kline.{TF}.{s}" for s in syms])
    threading.Thread(target=ws_ping, args=(ws,), daemon=True).start()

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
        # ВЫХОД по экстремумам формирующейся свечи (то же, что high/low в бэктесте)
        with state_lock: is_open = state.get(sym, {}).get("position") == "open"
        if is_open:
            feed_price(sym, item["high"]); feed_price(sym, item["low"])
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
    threading.Thread(target=ws_ping, args=(ws,), daemon=True).start()

def on_tickers_message(ws, message):
    touch_ws("ticker")
    try: data = json.loads(message)
    except Exception: return
    topic = data.get("topic", "")
    if not topic.startswith("tickers."): return
    sym = topic.split(".")[-1]
    d = data.get("data") or {}
    try: price = float(d.get("lastPrice") or 0)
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
        if ks > WS_SILENCE_TIMEOUT and WS_KLINE_APP:
            try: WS_KLINE_APP.close()
            except Exception: pass
        if ts > WS_SILENCE_TIMEOUT and WS_TICKER_APP:
            try: WS_TICKER_APP.close()
            except Exception: pass

# ==================== ПРОГРЕВ / РЕСИНК / БОКОВИКИ ====================
def seed_bars(symbols=None):
    with pairs_lock: syms = list(symbols or PAIRS)
    syms = list(dict.fromkeys(syms + ["BTCUSDT"]))
    done = 0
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
            if stale:
                logger.info("resync %d пар", len(stale)); seed_bars(stale)
        except Exception as e: logger.warning("resync: %s", e)

def universe_loop():
    while not STOP_EVENT.is_set():
        time.sleep(UNIVERSE_REFRESH_S)
        try:
            new = get_universe()
            if not new: continue
            with pairs_lock:
                old = set(PAIRS); PAIRS[:] = new
            added = [s for s in new if s not in old]
            if added:
                seed_bars(added)
                if WS_KLINE_APP and WS_KLINE_CONNECTED.is_set():
                    _sub(WS_KLINE_APP, [f"kline.{TF}.{s}" for s in added])
            logger.info("universe обновлён: %d пар (+%d)", len(new), len(added))
            if CONSOL_ENABLED: refresh_consolidations()
        except Exception as e: logger.warning("universe: %s", e)

def refresh_consolidations():
    global CONSOLIDATIONS
    with pairs_lock: syms = list(PAIRS)[:CONSOL_TOP]
    out = []
    for s in syms:
        if STOP_EVENT.is_set(): return
        df = fetch_klines(s, "D", CONSOL_DAYS + 15)
        if df is None or len(df) < CONSOL_DAYS + 2: continue
        d = drop_forming(df, "D").tail(CONSOL_DAYS)
        hi, lo, cl = float(d["high"].max()), float(d["low"].min()), float(d["close"].iloc[-1])
        if lo <= 0 or cl <= 0 or hi <= lo: continue
        rp = (hi - lo) / lo * 100.0
        if not (CONSOL_MIN_PCT <= rp <= CONSOL_MAX_PCT): continue
        try: av = float(adx(drop_forming(df, "D")).iloc[-1])
        except Exception: av = 0.0
        with price_lock: cur = CURRENT_PRICE.get(s, cl)
        out.append({"symbol": s, "upper": hi, "lower": lo, "range_pct": rp,
                    "adx": av if math.isfinite(av) else 0.0, "price": cur,
                    "dist_pct": (hi - cur) / cur * 100.0 if cur > 0 else 999})
        time.sleep(0.06)
    out.sort(key=lambda x: x["dist_pct"])
    with scan_lock: CONSOLIDATIONS = out[:30]

# ==================== СТАТУС ====================
def build_candidates():
    with armed_lock: armed = set(ARMED.keys())
    with an_lock: items = list(LAST_ANALYSIS.items())
    rows = []
    for s, a in items:
        if time.time() - a["ts"] > 3 * CANDLE_SEC: continue
        rows.append({"symbol": s, "price": a["close"], "rsi": a["rsi"], "adx": a["adx"],
                     "vol": a["vol"], "trend15": a["trend15"], "armed": s in armed})
    rows.sort(key=lambda x: (not x["armed"], not x["trend15"], -x["vol"]))
    with scan_lock:
        global CANDIDATES
        CANDIDATES = rows[:30]
    return rows[:10]

def send_status():
    now = time.time()
    with state_lock: opens = [(s, dict(p)) for s, p in state.items() if p.get("position") == "open"]
    with cb_lock:
        pu = float(cb.get("paused_until", 0)); paused = now < pu
        pmin = max(0, int((pu - now) / 60)); day = float(cb.get("day_pnl", 0)); cons = int(cb.get("consec", 0))
    g_ok, btc_r, br_r = guards_ok()
    with armed_lock: ac = len(ARMED)
    with ws_lock: tc = len(WS_TICKER_PAIRS)
    with pairs_lock: pc = len(PAIRS)
    with ohlc_lock: warm = sum(1 for b in OHLC.values() if len(b) >= 80)
    cands = build_candidates()
    with scan_lock: cons_list = list(CONSOLIDATIONS)
    L = [f"📡 <b>СТАТУС v23 SWEEP</b> | <i>{datetime.now(timezone.utc):%d.%m.%Y %H:%M} UTC</i>",
         "━━━━━━━━━━━━━━━━━━━━━",
         f"🔹 Пар: <b>{pc}</b> · буфер готов: <b>{warm}</b> · WS tickers: <b>{tc}/{WS_TICKER_MAX}</b>",
         f"🔹 BTC: <b>{esc(btc_r)}</b> · Breadth: <b>{esc(br_r)}</b>",
         f"🔹 CB: <b>{'⏸ ' + str(pmin) + 'м' if paused else 'OK'}</b> · сегодня {day:+.2f}% · серия {cons}",
         f"🔹 Позиций: <b>{len(opens)}/{MAX_OPEN_POSITIONS}</b> · armed: <b>{ac}</b>",
         f"🔹 Параметры: <i>{esc(P.get('_source','?'))}</i> · стоп {P['stop_atr']}ATR · тейк {P['tp_rr']}R · холд {P['hold_candles']}",
         "━━━━━━━━━━━━━━━━━━━━━"]
    if opens:
        L.append("💰 <b>ПОЗИЦИИ (SHORT)</b>")
        for s, p in opens:
            e = float(p["entry"]); cur = CURRENT_PRICE.get(s, e)
            pnl = (e - cur) / e * 100 if e > 0 else 0
            L.append(f"🔻 {tv_link(s)} {e:.6g}→{cur:.6g} · 🛑{float(p['stop']):.6g} "
                     f"🎯{float(p['target']):.6g} · {'🟢' if pnl>0 else '🔴'}{pnl:+.2f}%"
                     f"{' · 🔒BE' if p.get('be_moved') else ''}")
    else:
        L.append("💰 Позиций нет")
    L += ["", "🔵 <b>КАНДИДАТЫ</b>", "<blockquote expandable>"]
    if cands:
        for i, c in enumerate(cands, 1):
            L.append(f"{'⏳' if c['armed'] else ''}{i}.{tv_link(c['symbol'])} "
                     f"RSI{c['rsi']:.0f} ADX{c['adx']:.0f} V{c['vol']:.1f}x "
                     f"{'📉' if c['trend15'] else '📈'} 💰{c['price']:.6g}")
    else:
        L.append("— нет данных (идёт прогрев буферов)")
    L += ["</blockquote>", "", "🟡 <b>БОКОВИКИ (20 ДНЕЙ)</b>", "<blockquote expandable>"]
    if cons_list:
        for i, c in enumerate(cons_list[:8], 1):
            d = c["dist_pct"]
            mark = "🔥" if d <= 1 else ("⚡" if d <= 3 else "")
            L.append(f"{mark}{i}.{tv_link(c['symbol'])} {c['range_pct']:.1f}% ADX{c['adx']:.0f} "
                     f"🚀{c['upper']:.6g} 💰{c['price']:.6g} ({d:.1f}%)")
    else:
        L.append("— считается")
    L += ["</blockquote>", "", "━━━━━━━━━━━━━━━━━━━━━",
          "🛡 v23: единое ядро с бэктестом · вход по закрытию свечи из WS",
          "/status · /params · /help · /start · /stop"]
    send_telegram("\n".join(L))

def send_params():
    m = {}
    if os.path.exists(PARAMS_FILE):
        try: m = json.load(open(PARAMS_FILE, encoding="utf-8")).get("metrics", {})
        except Exception: pass
    L = ["⚙️ <b>ПАРАМЕТРЫ v23</b>", f"Источник: <i>{esc(P.get('_source','?'))}</i>"]
    for k in DEFAULTS:
        L.append(f"• {k}: <b>{esc(P[k])}</b>")
    if m:
        L += ["", "📊 <b>БЭКТЕСТ</b>",
              f"Пар {m.get('pairs')} · {m.get('days')} сут · сетапов {m.get('setups')}"]
        for tag in ("is", "oos", "all"):
            if m.get(tag): L.append(f"{tag.upper()}: {_fmt_m(m[tag])}")
    send_telegram("\n".join(L))

def polling_loop():
    if not TELEGRAM_BOT_TOKEN: return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    offset = 0
    while not STOP_EVENT.is_set():
        try:
            j = SESSION.get(url, params={"offset": offset, "timeout": 30,
                            "allowed_updates": json.dumps(["message"])}, timeout=40).json()
            if not j.get("ok"): time.sleep(5); continue
            for u in j.get("result", []):
                offset = max(offset, int(u.get("update_id", 0)) + 1)
                msg = u.get("message") or {}
                cid = (msg.get("chat") or {}).get("id")
                text = (msg.get("text") or "").strip().lower()
                if not cid or not text: continue
                if text == "/start":
                    _post(cid, "🟢 <b>Подписка оформлена</b>\nv23 SWEEP." if add_subscriber(cid) else "✅ Вы уже подписаны.")
                elif text == "/stop":
                    _post(cid, "🔴 Вы отписаны." if remove_subscriber(cid) else "Вы не подписаны.")
                elif text == "/status": threading.Thread(target=send_status, daemon=True).start()
                elif text == "/params": threading.Thread(target=send_params, daemon=True).start()
                elif text == "/help":
                    _post(cid, "📡 <b>v23 SWEEP</b>\nВход: Sweep High на закрытии 15m свечи из WS.\n"
                               "Выход: WS-tickers + high/low свечи, BE/трейлинг/тайм-стоп.\n"
                               "Команды: /start /stop /status /params /help")
        except Exception: time.sleep(5)

def manage_loop():
    global LAST_SAVE_TS
    now = time.time()
    next_status, next_tick, next_cand = now + 180, now + 30, now + 60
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
                if pr: feed_price(s, pr)
            if now - LAST_SAVE_TS > 60: save_state(); LAST_SAVE_TS = now
        except Exception as e: logger.exception("manage: %s", e)
        time.sleep(MANAGE_SLEEP_S)

def handle_stop(signum, frame):
    STOP_EVENT.set(); save_state(); save_cb(); raise SystemExit(0)

def run_scan(params_path=PARAMS_FILE):
    global P
    P = load_params(params_path)
    load_state(); load_cb(); load_subscribers()
    logger.info("v23 SCAN start | params=%s", P.get("_source"))
    pairs = get_universe()
    if not pairs: raise SystemExit("Не удалось получить вселенную")
    with pairs_lock: PAIRS[:] = pairs
    logger.info("Universe: %d пар по обороту", len(pairs))
    signal.signal(signal.SIGTERM, handle_stop); signal.signal(signal.SIGINT, handle_stop)
    threading.Thread(target=seed_bars, daemon=True).start()
    threading.Thread(target=signal_worker, daemon=True).start()
    threading.Thread(target=run_kline_ws, daemon=True).start()
    threading.Thread(target=run_tickers_ws, daemon=True).start()
    threading.Thread(target=watchdog_loop, daemon=True).start()
    threading.Thread(target=resync_loop, daemon=True).start()
    threading.Thread(target=universe_loop, daemon=True).start()
    threading.Thread(target=polling_loop, daemon=True).start()
    if CONSOL_ENABLED: threading.Thread(target=refresh_consolidations, daemon=True).start()
    send_telegram(f"🟢 <b>Bybit Scanner v23 SWEEP запущен</b>\n"
                  f"Пар по обороту: <b>{len(pairs)}</b>\n"
                  f"Вход — по закрытию 15m свечи из WebSocket.\n"
                  f"Стоп {P['stop_atr']} ATR · тейк {P['tp_rr']}R · холд {P['hold_candles']} свечей\n"
                  f"BE при +{P['be_at_r']}R · трейлинг {P['trail_atr']} ATR\n"
                  f"Параметры: <i>{esc(P.get('_source','?'))}</i>")
    manage_loop()

# ==================== ДИСПЕТЧЕР ====================
def main():
    ap = argparse.ArgumentParser(description="Bybit Sweep v23 — backtest + live scan в одном файле")
    ap.add_argument("--mode", choices=["scan", "backtest"], default="scan")
    ap.add_argument("--days", type=int, default=BT_DAYS)
    ap.add_argument("--pairs", type=int, default=BT_TOP_N)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--params", default=PARAMS_FILE)
    ap.add_argument("--log-level", default="INFO")
    a = ap.parse_args()
    setup_logging(getattr(logging, a.log_level.upper(), logging.INFO))
    if a.mode == "backtest":
        run_backtest(days=a.days, top_n=a.pairs, use_cache=not a.no_cache,
                     quick=a.quick, params_path=a.params)
    else:
        run_scan(a.params)

if __name__ == "__main__":
    main()

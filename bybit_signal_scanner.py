"""Bybit Sweep v26. Только виртуальные сделки. Python 3.10+
python -m pip install pandas numpy
python bybit_signal_scanner.py --self-test
python bybit_signal_scanner.py
Telegram: TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID в окружении.
Храните paper_account_v26.json рядом со скриптом. Даты и суточный лимит в UTC.
"""
import subprocess, argparse, socket, signal
import json, time, threading, queue, os, sys, math, tempfile, logging
from pathlib import Path
from datetime import datetime, timezone
from urllib.request import urlopen
from urllib.parse import urlencode
import pandas as pd
import numpy as np
STABLE_BASES = {"EUR","GBP","JPY","AUD","CAD","CHF","TRY","BRL","MXN","INR","SGD","HKD","ZAR","NZD",
 "NOK","SEK","USDC","DAI","TUSD","FDUSD","PYUSD","USDD","USDE","USDS","RLUSD","USDX","USD1","GUSD",
 "BUSD","USDP","USTC","USDY","SUSD","LUSD","FRAX","WUSD","XUSD","DUSD","AUSD","USDF","USD0","EURT",
 "EURS","EURI","USDR","USDTB","EURQ","EUROP","FRNT","BRL1","XAUT","PAXG","BTC","ETH"}
TRADFI_BASES = {
    "AAPL","AMZN","GOOGL","GOOG","META","MSFT","NVDA","TSLA","MSTR","COIN","HOOD",
    "MARA","RIOT","PLTR","AMD","NFLX","BABA","INTC","ORCL","AVGO","SMCI","QCOM",
    "JPM","BAC","WFC","GS","MS","WMT","COST","DIS","BA","NKE","PFE","LLY","UNH",
    "XOM","CVX","OXY","BRKB","BRK-B","SPY","QQQ","TQQQ","SQQQ","IWM","DIA",
    "SOXL","SOXS","TLT","GLD","SLV","USO","XAU","XAG","XAUT","PAXG","WTI",
    "USOIL","UKOIL","NG","COPPER","US500","US100","US30","NAS100",
    "SPX500","GER40","UK100","JP225","VIX","VXX","UVXY",
    "SAMSUNG","SKHY","SKHYNIX","SNDK","SNXX","KORU","DRAM",
    "SPCX","CL","BZ","MU","CRWV","EWY","GPRO",
    "NVD","NBIS","CRCL","MUU","BMNR","MELI"
}
EXCLUDED_BASES = STABLE_BASES | TRADFI_BASES

DEFAULTS = {
    "accum_lookback": 20, "accum_range_atr": 4.0, "sweep_lookback": 10, "sweep_pen_atr": 0.3,
    "rsi": [40, 80], "adx": [10, 60], "vol": 1.1, "cvd": False, "trend_h1": True,
    "guards": True, "guards_side": "both", "allow_long": True, "allow_short": True,
    "stop_atr": 2.0, "tp_rr": 1.5, "hold_candles": 40, "min_stop_pct": 0.30,
    "be_at_r": 1.0, "be_offset_r": 0.1, "trail_atr": 2.5, "fee_pct": 0.24,
}
BTC_DROP_6H_PCT, BTC_ADX_BLOCK = -3.5, 50
BREADTH_MED_BLOCK, BREADTH_MED_UNBLOCK = 38.0, 42.0
BREADTH_LOW_PCT, BREADTH_MIN_SAMPLES = 60.0, 20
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
            "trend_h1": bool(r["ema9"] < r["ema21"] if side == "short" else r["ema9"] > r["ema21"])}

def passes_filters(s, P):
    if P["trend_h1"] and not s["trend_h1"]: return False
    if not (P["rsi"][0] <= s["rsi"] <= P["rsi"][1]): return False
    if not (P["adx"][0] <= s["adx"] <= P["adx"][1]): return False
    if s["vol_ratio"] < P["vol"]: return False
    if P["cvd"]:
        if s["side"] == "short" and s["cvd"] >= 0: return False
        if s["side"] == "long" and s["cvd"] <= 0: return False
    return True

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

def btc_guard_series(df):
    c = df["close"]
    chg6 = (c / c.shift(6) - 1.0) * 100.0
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


P = dict(DEFAULTS, allow_short=False, stop_atr=2.5, tp_rr=2.5, hold_candles=64,
         vol=1., trend_h1=True, min_stop_pct=.6)
FEE, SLIP = .0012, .0003
FILE = Path(__file__).resolve().with_name('paper_account_v26.json')
TOKEN, CHAT = (os.getenv(k,'').strip() for k in ('TELEGRAM_BOT_TOKEN','TELEGRAM_CHAT_ID'))
outbox, scans = queue.Queue(), queue.Queue()
snapshot = 'Загрузка виртуального счёта…'
market = 'Ожидание закрытой H1'
last_ok = 0

def day(t):
    return datetime.fromtimestamp(t, timezone.utc).date().isoformat()

def fresh(t):
    return dict(wallet=100., positions={}, trades=[], high=100., dd=0., day=day(t),
                base=100., blocked=False, pause=0, streak=0, last={}, entries=[],
                seen={}, gaps=0, tick=0, fees=0., funding=0.)

def save(a, path=FILE):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w',encoding='utf8') as f:
        json.dump(a,f,ensure_ascii=False,allow_nan=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)

def load(path=FILE):
    if not path.exists():
        return fresh(time.time())
    a=json.loads(path.read_text(encoding='utf8'))
    if not fresh(0).keys() <= a.keys() or not math.isfinite(a['wallet']):
        raise ValueError('Проверьте paper_account_v26.json. Сброс отменён.')
    return a

def totals(a):
    ps=list(a['positions'].values())
    unreal=sum((p['mark']-p['entry'])*p['qty'] for p in ps)
    eq=a['wallet']+unreal
    used=sum(p['qty']*p['entry'] for p in ps)
    free=max(0,min(eq,a['wallet'])-used)
    cap=max(0,min(eq*.1,a['wallet']*.1,free/(1+FEE)))
    return eq,unreal,used,free,math.floor(cap*100)/100

def protect(a,t):
    eq=totals(a)[0]
    if day(t)!=a['day']:
        a.update(day=day(t),base=eq,blocked=False)
    a['high']=max(a['high'],eq)
    a['dd']=max(a['dd'],100*(1-eq/a['high']))
    if eq<=.98*a['base']:
        a['blocked']=True

def reason(a,t):
    if a.get("halted"): return "ТЕСТ ЗАВЕРШЁН • /newtest"
    if a['blocked']: return 'стоп до 00:00 UTC (−2%)'
    if t<a['pause']: return 'пауза после убытков'
    if len(a['positions'])>=3: return 'лимит 3 позиции'
    if a['entries'] and t-a['entries'][-1]<1800: return 'интервал 30 мин'
    return 'разрешены'

def status(a,t):
    eq,u,m,f,c=totals(a)
    n=len(a['trades'])
    w=sum(x['net']>0 for x in a['trades'])
    lines=['📡 СТАТУС v26 • ВИРТУАЛЬНЫЙ СЧЁТ • LONG 1×',
           f"📌 ОТКРЫТЫЕ ПОЗИЦИИ ({len(a['positions'])}/3):"]
    if not a['positions']:
        lines.append('— нет открытых позиций')
    for s,p in a['positions'].items():
        e=p['entry']; mk=p['mark']; qty=p['qty']
        pnl_usd=(mk-e)*qty
        pnl_pct=(mk/e-1)*100
        sl_pct=(p['stop']/e-1)*100
        tp_pct=(p['target']/e-1)*100
        stage=p.get('stage',0)
        if stage<3:
            nxt_r=(.75,1.,1.5)[stage]
            nxt=e+nxt_r*p['risk']
            nxt_txt=f"след. {nxt_r}R @ {nxt:.6g}"
        else:
            nxt_txt=f"остаток до TP {p['target']:.6g}"
        lines.append(
            f"🔹 {s} • {p['qty']*p['entry']:.2f} USDT\n"
            f"   {e:.6g} → {mk:.6g} ({pnl_pct:+.2f}%) • {pnl_usd:+.4f} USDT\n"
            f"   🛑 SL {p['stop']:.6g} ({sl_pct:+.2f}%) | 🎯 TP {p['target']:.6g} ({tp_pct:+.2f}%)\n"
            f"   MFE {p['mfe']:+.2f}% | MAE {p['mae']:+.2f}% | частичных: {stage}/3 | {nxt_txt}"
        )
    lines += [
        '',
        '💰 КАПИТАЛ И БАЛАНС:',
        f"• Капитал: {eq:.4f} USDT ({100*(eq/a.get('inflow',100.)-1):+.2f}%)",
        f"• Баланс: {a['wallet']:.4f} | плавающий: {u:+.4f}",
        f"• Занято: {m:.2f} | свободно: {f:.2f} | лимит входа: {c:.2f}",
        f"• За {a['day']} UTC: {eq-a['base']:+.4f} USDT | макс. просадка: {a['dd']:.2f}%",
        f"• Комиссии: {a['fees']:.4f} | funding: {a['funding']:+.4f}",
        '',
        '📊 ТОРГОВЛЯ И РЫНОК:',
        f"• Входы: {reason(a,t)} | открыто {len(a['positions'])}/3",
        f"• Закрыто: {n} (в плюс {w}) | серия потерь: {a['streak']} | разрывы: {a['gaps']}",
        f"• Рынок: {market}"
    ]
    for x in a['trades'][-3:]:
        lines.append(f"  ↳ {x['symbol']} {x['why']} {x['net']:+.4f} USDT")
    return '\n'.join(lines)
def enter(a,s,signal,q,t,min_tp=5):
    if signal.get("side","long")!="long": return
    if (s[:-4] if s.endswith("USDT") else s) in EXCLUDED_BASES: return
    if reason(a,t)!='разрешены' or s in a['positions'] or t<a['last'].get(s,0): return
    bid,ask,mark,rate,due=q
    e=ask*(1+SLIP)
    if ask/bid>1.0015 or abs(e/signal['entry']-1)>.005: return
    lv=build_levels('long',e,signal['sweep_level'],signal['atr'],P)
    if not lv or not .6<=lv['risk_pct']<=8 or lv['target']/e<1+min_tp/100-1e-10: return
    cap=totals(a)[4]
    # Ограничиваем расчётную потерю до 0.5% с учётом комиссий.
    cost=1-lv['stop']*(1-SLIP)/e+2*FEE
    size=min(cap,math.floor(totals(a)[0]*.005/cost*100)/100)
    if size<.01: return
    qty=size/e
    fee=size*FEE
    a['wallet']-=fee
    a['fees']+=fee
    a['positions'][s]=dict(**lv,entry=e,qty=qty,initial=size,mark=mark,at=t,
        best=bid,atr=signal['atr'],mfe=0.,mae=0.,net=-fee,stage=0,rate=rate,due=due,
        signal=signal,legs=[],symbol=s)
    a['entries']=[t]
    a['seen'][s]=signal['ts']
    return f"🟢 ВХОД LONG {s} • 1× • {size:.2f} USDT по {e:.8g}\nSL {lv['stop']:.8g} (−{lv['risk_pct']:.2f}%) • TP {lv['target']:.8g} (+{lv['risk_pct']*2.5:.2f}%)"

def sell(a,p,price,qty,t,why):
    fill=price*(1-SLIP)
    fee=fill*qty*FEE
    delta=(fill-p['entry'])*qty-fee
    a['wallet']+=delta
    a['fees']+=fee
    p['net']+=delta
    p['qty']-=qty
    p['legs'].append(dict(at=t,fill=fill,qty=qty,why=why,delta=delta))
    s=p['symbol']
    if p['qty']<1e-10*p['initial']/p['entry']:
        p.update(why=why,closed=t)
        a['trades'].append(a['positions'].pop(s))
        loss=p['net']<0
        a['last'][s]=t+(86400 if loss else 14400)
        a['streak']=a['streak']+1 if loss else 0
        if a['streak']>=3:
            a['pause']=t+21600
        return f"🏁 ВЫХОД LONG {s} • {why} • {p['entry']:.8g} → {fill:.8g} • всего {p['net']:+.4f} USDT"
    return f'🟡 ЧАСТИЧНЫЙ ВЫХОД {s} • {why} • цена {fill:.8g} • {delta:+.4f} USDT'

def update(a,p,q,t):
    bid,ask,mark,rate,due=q
    if t<=p.get('updated',p['at']): return []
    p['updated']=t
    p['mark']=mark
    if 0<p['due']<=t and p['due']>p['at']:
        amount=-p['qty']*mark*p['rate']
        a['wallet']+=amount
        a['funding']+=amount
        p['net']+=amount
    p['due']=due if due>t else 0
    p['rate']=rate
    e=p['entry']
    pct=(bid/e-1)*100
    p['mfe']=max(p['mfe'],pct)
    p['mae']=min(p['mae'],pct)
    p['best']=max(p['best'],bid)
    # Stops are market exits and may slip through the stop level. Profit
    # targets/partials are modeled as resting limits: never award price
    # improvement beyond the requested level in the historical simulation.
    if bid<=p['stop']:
        why='трейлинг' if p['stage']>=2 else 'стоп'
        return [sell(a,p,bid,p['qty'],t,why)]
    if bid>=p['target']:
        return [sell(a,p,p['target'],p['qty'],t,'цель')]
    if t-p['at']>=3600*P['hold_candles']:
        return [sell(a,p,bid,p['qty'],t,'64 ч')]
    old_stage=p["stage"]
    events=[]
    for i,r in enumerate((.75,1.,1.5),1):
        if p['stage']<i and bid>=e+r*p['risk']:
            level=e+r*p['risk']
            events.append(sell(a,p,level,p['initial']/e/4,t,f'25% на {r}R'))
            p['stage']=i
    if p['stage']>=2:
        p['stop']=max(p['stop'],e+.1*p['risk'],p['best']-2.5*p['atr'])
    if old_stage<2<=p["stage"]:
        events.append(f"🔒 {p['symbol']} • перенос стопа в прибыль {p['stop']:.8g} • трейлинг включён")
    return events

def public(endpoint,**params):
    url='https://api.bybit.com/v5/market/'+endpoint+'?'+urlencode(dict(category='linear',**params))
    last=None
    for attempt in range(6):
        try:
            with urlopen(url,timeout=10) as r:
                j=json.load(r)
            code=j.get('retCode')
            if code==10006:
                time.sleep(2.0*(attempt+1))
                continue
            if code!=0: raise ValueError(code)
            stamp=int(j['time'])/1000
            if abs(time.time()-stamp)>15: raise ValueError('Устаревший ответ. Проверьте часы.')
            return stamp,j['result']['list']
        except Exception as exc:
            last=exc
            time.sleep(1.0*(attempt+1))
    raise last if last else ValueError('public failed')

def quotes():
    t,rows=public('tickers')
    prices,volume={},[]
    for x in rows:
        s=x['symbol']
        if not s.endswith('USDT') or not x.get('nextFundingTime'): continue
        try:
            q=tuple(float(x[k]) for k in ('bid1Price','ask1Price','markPrice','fundingRate'))+(int(x['nextFundingTime'])/1000,)
            if not all(map(math.isfinite,q)) or not 0<q[0]<=q[1] or q[2]<=0: continue
            prices[s]=q
            v=float(x['turnover24h'])
            if v>=300000 and s[:-4] not in EXCLUDED_BASES: volume.append((v,s))
        except (ValueError,TypeError,KeyError): continue
    if 'BTCUSDT' not in prices: raise ValueError('Нет котировок BTC')
    return t,prices,[s for _,s in sorted(volume,reverse=True)[:100]]

def history(s,hour):
    _,rows=public('kline',symbol=s,interval='60',end=hour*1000-1,limit=500)
    d=pd.DataFrame([list(map(float,x[:6])) for x in reversed(rows)],
        columns=['start','open','high','low','close','volume'])
    if len(d)<100 or d.start.iloc[-1]!=(hour-3600)*1000 or not d.start.diff().dropna().eq(3600000).all():
        raise ValueError('Неполная история')
    return d

def scan(symbols,hour):
    try:
        btc=history('BTCUSDT',hour)
        if not btc_guard_series(btc).iloc[-1]:
            scans.put((hour,{},'BTC • входы закрыты'))
            return
        pool,rs,watch,flat={},{},[],[]
        for s in symbols:
            if (s[:-4] if s.endswith("USDT") else s) in EXCLUDED_BASES: continue
            if time.time()>hour+3600: break
            time.sleep(.13)
            try:
                d=prepare(history(s,hour),P)
                rs[s]=pd.Series(d.rsi.values,index=d.start.values)
                r=d.iloc[-1]
                if math.isfinite(r.vol_ratio):
                    watch.append((float(r.vol_ratio),f'{s} RSI {r.rsi:.0f} ADX {r.adx:.0f} V{r.vol_ratio:.1f}×'))
                if len(d)>=480:
                    hi,lo=d.high.tail(480).max(),d.low.tail(480).min()
                    if lo>0 and hi/lo<=1.25:
                        flat.append((hi/r.close,f'{s} • {(hi/lo-1)*100:.1f}% • до верха {(hi/r.close-1)*100:.1f}%'))
                z=setup_at(d,len(d)-1,P)
                if z and passes_filters(z,P) and d.low.tail(3).min()<=z['sweep_level']:
                    pool[s]=z
            except Exception:
                logging.warning('Нет истории %s',s)
        if len(rs)<max(20,len(symbols)*.6) or sum(pd.notna(v.iloc[-1]) for v in rs.values())<20:
            raise ValueError('Мало данных')
        ok=bool(breadth_guard_series(rs)[0].iloc[-1])
        med=float(np.nanmedian([v.iloc[-1] for v in rs.values()]))
        info=f"H1 • {len(rs)} пар • BTC OK • медиана RSI {med:.1f} • "+('OK' if ok else 'блок')
        info+='\n🔵 По объёму: '+' | '.join(v for _,v in sorted(watch,reverse=True)[:5])
        info+='\n🟡 Боковики 20 дней: '+(' | '.join(v for _,v in sorted(flat)[:4]) or 'нет')
        scans.put((hour,pool if ok else {},info))
    except Exception as exc:
        scans.put((hour,{},'Ошибка H1 • '+type(exc).__name__))


ROOT=FILE.parent
BT=ROOT/'backtest_results_v26.json'
SUB=ROOT/'subscribers_v26.json'
RUN=ROOT/'auto_state_v26.json'
choices={}
targets=set()
allowed=set()
mode='scan'
feeds=queue.Queue(10000)
watched=()
ws_seen=0
auto_msg='AUTO выключен'
PARAMS=('H1 LONG • топ-100 USDT perpetual • стоп 2.5 ATR за минимумом, ≤8% • цель 2.5R ≥7% • '
        'RSI 40–80, ADX 10–60, объём ≥1× • свежий минимум за 3 ч • окно 30 мин от закрытия • '
        '25% на 0.75/1/1.5R, трейлинг с 1R, остаток до 2.5R или 64 ч • комиссия 0.12% и скольжение 0.03% за сторону')
HELP=('/status /balance /positions /profit /stats /risk /trades /history /market /params /auto /backtest\n'
      '/bank /deposit /deposits /cancel /newtest • новый счёт по подтверждению владельца. /start и /stop включают и отключают сообщения. Виртуальная торговля продолжается.')
def read(path,default):
    return json.loads(path.read_text(encoding='utf8')) if path.exists() else default

def recipients():
    global allowed,targets
    old=read(ROOT/'subscribers_v25.json',{'ids':[]})
    allowed={str(int(x)) for x in old['ids']}
    if CHAT: allowed.add(str(int(CHAT)))
    if owner(): allowed.add(owner())
    targets=allowed-set(read(SUB,{'off':[]})['off'])

def tg(method,**data):
    url='https://api.telegram.org/bot'+TOKEN+'/'+method
    with urlopen(url,data=urlencode(data).encode(),timeout=22) as r:
        j=json.load(r)
    if not j['ok']: raise ValueError()
    return j['result']

def publish(body):
    print(body,flush=True)
    if TOKEN:
        for cid in targets.copy(): outbox.put((cid,body))

def sender():
    while True:
        cid,body,*opt=outbox.get()
        rows=opt[0] if opt else (keyboard(cid) if 'ОБЩИЙ БАНК' in body else [])
        kw={}
        if rows:
            kw['reply_markup']=json.dumps({'inline_keyboard':[[{'text':v,'callback_data':k} for v,k in row] for row in rows]})
        for attempt in range(3):
            try:
                tg('sendMessage',chat_id=cid,text=body[:3900],**kw)
                break
            except Exception:
                logging.warning('Telegram: ошибка отправки')
                time.sleep(3)
        time.sleep(1.05)

def report():
    age=time.time()-last_ok
    return snapshot+('\n⚠️ Нет свежего снимка рынка. Новые входы отключены.' if age>20 else f'\nЦены {int(age)} с назад')

import secrets, re, copy
from decimal import Decimal
orders=queue.Queue(maxsize=1)
pending={}
custom={}
session_number=1
def owner():
    cid=os.getenv('TELEGRAM_OWNER_ID','').strip() or CHAT
    return cid if cid.isdecimal() and int(cid)>0 else ''

def init_bank(a,t):
    if 'bank' not in a:
        a['bank']=dict(deposits=[dict(at=a.get('started',t),cents=10000,kind='старт',session=1)],past=[])
    return a['bank']

def summary(a):
    values=[x['net'] for x in a['trades']]
    return dict(invested=a.get('inflow',100.),end=totals(a)[0],fees=a['fees'],funding=a['funding'],
                win=sum(max(v,0.) for v in values),loss=sum(min(v,0.) for v in values),
                n=len(values),wins=sum(v>0 for v in values))

def bank_report(a):
    b=a['bank']
    rows=b['past']+[summary(a)]
    invested=sum(x['cents'] for x in b['deposits'])/100
    reserve=math.fsum(x['end'] for x in b['past'])
    eq=reserve+rows[-1]['end']
    net=eq-invested
    total=lambda k: sum(x[k] for x in rows)
    txt=(f"🏦 ОБЩИЙ БАНК • виртуальные USDT\nВнесено {invested:.2f} • взносов {len(b['deposits'])} со стартом"
         f"\nРезерв {reserve:.4f} • весь капитал {eq:.4f}\nИтог {net:+.4f} USDT ({100*net/invested:+.2f}%)"
         f"\nЗакрытые сделки {total('n')} • прибыль +{total('win'):.4f} • потери {total('loss'):.4f}"
         f"\nКомиссии {total('fees'):.4f} • funding {total('funding'):+.4f} (учтены)")
    sessions=[f"№{i} • {x['invested']:.2f} → {x['end']:.4f} • {x['end']-x['invested']:+.4f}" for i,x in enumerate(rows,1)]
    return txt,'\n'.join(sessions[-30:])

def keyboard(cid):
    rows=[[('📊 Общая статистика','stats'),('📜 Взносы','log:0')],[('🔃 Обновить статус','refresh')]]
    if cid==owner(): rows.insert(0,[('🔄 Рестарт · 100 USDT','restart'),('➕ Пополнить','add')])
    return rows

def send_ui(cid,body,rows):
    outbox.put((cid,body,rows))

def confirm(cid,kind,cents):
    if cid!=owner(): return
    token=secrets.token_hex(8)
    pending[cid]=(token,time.monotonic()+90,kind,cents,session_number)
    desc=('Все позиции закроются виртуально по свежим ценам. Остаток уйдёт в резерв. '
          'В общий банк добавится 100 USDT, новая сессия начнётся со 100 USDT.' if kind=='restart'
          else f'Добавить {cents/100:.2f} виртуальных USDT на торговый счёт? Это взнос, а не прибыль.')
    send_ui(cid,desc+'\nПодтверждение действует 90 секунд.',[[('✅ Подтвердить','yes:'+token),('Отмена','no:'+token)]])

def handle(cid,action):
    if action=='refresh': send_ui(cid,report(),keyboard(cid)); return
    if action=='stats': send_ui(cid,choices.get('/bank',report()),keyboard(cid)); return
    if action.startswith('log:') and action[4:].isdigit():
        i=int(action[4:])
        items=choices.get('ledger',[])
        buttons=[]
        if i: buttons.append(('Новее','log:'+str(max(i-20,0))))
        if i+20<len(items): buttons.append(('Ранее','log:'+str(i+20)))
        send_ui(cid,'Взносы • UTC\n'+'\n'.join(items[i:i+20]),([buttons] if buttons else [])+keyboard(cid))
        return
    if cid!=owner():
        outbox.put((cid,'Изменения доступны владельцу в личном чате.'))
        return
    if action in ('restart','add','custom') or action.startswith('sum:'):
        pending.clear()
        custom.clear()
    if action=='restart': confirm(cid,action,10000)
    elif action=='add':
        send_ui(cid,'Выберите виртуальную сумму в USDT',[
            [(f'+{v}','sum:'+str(v)) for v in (10,25,50)],
            [('+100','sum:100'),('+500','sum:500'),('Своя сумма','custom')]])
    elif action=='custom':
        custom[cid]=time.monotonic()+120
        outbox.put((cid,'Введите сумму от 0,01 до 1 000 000 USDT, например 12,50. Отмена /cancel'))
    elif action in ('sum:10','sum:25','sum:50','sum:100','sum:500'):
        confirm(cid,'add',int(action[4:])*100)
    elif action.startswith(('yes:','no:')):
        item=pending.get(cid)
        if not item or action[4:]!=item[0] or time.monotonic()>item[1]:
            outbox.put((cid,'Подтверждение устарело или уже использовано.')); return
        pending.pop(cid)
        if action.startswith('no:'): outbox.put((cid,'Операция отменена.')); return
        try: orders.put_nowait((cid,*item))
        except queue.Full: outbox.put((cid,'Уже есть операция в обработке. Повторите позже.'))
        else: outbox.put((cid,'Принято. Ожидаю свежие цены до истечения подтверждения.'))

def custom_amount(cid,text):
    if cid!=owner() or time.monotonic()>custom.get(cid,0): return
    text=text.strip().replace(',','.')
    if re.fullmatch(r'[0-9]{1,7}(?:\.[0-9]{1,2})?',text):
        cents=int(Decimal(text)*100)
        if 1<=cents<=100000000:
            custom.pop(cid)
            confirm(cid,'add',cents)
            return
    outbox.put((cid,'Введите сумму цифрами, например 25 или 10,50.'))

def apply_order(a,t,prices,path=FILE):
    if orders.empty(): return a,[]
    cid,token,until,kind,cents,number=orders.get_nowait()
    b=a['bank']
    if (cid!=owner() or time.monotonic()>until or number!=len(b['past'])+1
        or any(x.get('id')==token for x in b['deposits']) or set(a['positions'])-prices.keys()):
        outbox.put((cid,'Операция отклонена. Проверьте сессию, код и доступность цен.'))
        return a,[]
    events=[]
    a=copy.deepcopy(a)
    b=a['bank']
    amount=cents/100
    if kind=='restart':
        for s,p in list(a['positions'].items()):
            events.append(sell(a,p,prices[s][0],p['qty'],t,'рестарт'))
        archive=ROOT/f'archive_v26_{number}_{token}.json'
        row=summary(a)
        row.update(at=t,archive=archive.name)
        save({k:v for k,v in a.items() if k!='bank'},archive)
        b['past'].append(row)
        a=fresh(t)
        # Track this session's own invested capital; the lifetime total lives in bank['deposits'].
        a['inflow']=amount
        a.update(bank=b,started=t,tick=t)
        events.append(f"🔄 Остаток {row['end']:.4f} в резерве. Новая сессия №{number+1} • +100 USDT")
    else:
        eq=totals(a)[0]
        a['wallet']+=amount
        a['inflow']=a.get('inflow',100.)+amount
        a['base']+=amount
        a['high']=a['high']*(eq+amount)/eq if eq>0 else max(eq+amount,.01)
        if totals(a)[4]>=.01: a['halted']=False
        events.append(f'➕ Виртуальное пополнение +{amount:.2f} USDT • сессия №{number}')
    b['deposits'].append(dict(at=t,session=len(b['past'])+1,cents=cents,kind='рестарт' if kind=='restart' else 'пополнение',id=token))
    a.setdefault('daily',{})[day(t)]=totals(a)[0]
    save(a,path)
    if cid not in targets: outbox.put((cid,'\n'.join(events)))
    return a,events

def check_capital(a,prices,t):
    events=[]
    eq=totals(a)[0]
    if eq<=0 or (not a['positions'] and totals(a)[4]<.01):
        if not a.get('halted'):
            events.append('🛑 Тест остановлен. Капитал исчерпан или лимит входа меньше 0.01 USDT. Автопополнения нет. /newtest')
        a['halted']=True
    if a.get('halted'):
        for s,p in list(a['positions'].items()):
            if s in prices: events.append(sell(a,p,prices[s][0],p['qty'],t,'остановка счёта'))
    elif eq<=80 and not a.get('warned'):
        a['warned']=True
        events.append('⚠️ Капитал достиг 80 USDT или ниже. Проверьте /stats.')
    return events

def answer(cid,cmd):
    if cmd=='/cancel':
        pending.pop(cid,None)
        custom.pop(cid,None)
        return 'Неподтверждённые операции отменены.'
    if cmd in ('/stop','/start'):
        if cmd=='/stop': targets.discard(cid)
        else: targets.add(cid)
        save({'off':list(allowed-targets)},SUB)
        return 'Рассылка отключена. Симуляция продолжается.' if cmd=='/stop' else report()
    if cmd in ('/status','/positions','/balance'): return report()
    if cmd=='/params': return PARAMS
    if cmd=='/auto': return auto_msg
    if cmd=='/backtest': return read(BT,{}).get('report','Пока нет завершённого теста H1')
    if cmd=='/market': return market
    return choices.get(cmd,HELP)

def polling():
    offset=0
    while True:
        try:
            for u in tg('getUpdates',offset=offset,timeout=10,allowed_updates='["message","callback_query"]'):
                offset=u['update_id']+1
                cb=u.get('callback_query')
                if cb:
                    try: tg('answerCallbackQuery',callback_query_id=cb['id'])
                    except Exception: pass
                    cid=str(cb.get('message',{}).get('chat',{}).get('id'))
                    who=str(cb.get('from',{}).get('id'))
                    if cid in allowed and (cid.startswith('-') or who==cid): handle(cid,cb.get('data',''))
                    continue
                m=u.get('message',{})
                cid=str(m.get('chat',{}).get('id'))
                if cid not in allowed or time.time()-m.get('date',0)>180: continue
                cmd=m.get('text','').split('@')[0].strip()
                if cmd in ('/newtest','/deposit','/deposits'):
                    handle(cid,{'/newtest':'restart','/deposit':'add','/deposits':'log:0'}[cmd])
                elif cmd.startswith('/'): outbox.put((cid,answer(cid,cmd)))
                elif cid in custom: custom_amount(cid,cmd)
        except Exception:
            logging.warning('Telegram: проверьте токен и второй экземпляр бота')
            time.sleep(5)

def stats(a):
    rows=a['trades']
    values=[x['net'] for x in rows]
    gp=sum(max(x,0) for x in values)
    gl=-sum(min(x,0) for x in values)
    pf=f'{gp/gl:.2f}' if gl else '—'
    n=len(rows)
    wr=f'{sum(v>0 for v in values)*100/n:.1f}%' if n else '—'
    return f'Закрыто {n} • WR {wr} • PF {pf} • итог {sum(values):+.4f} USDT • DD {a["dd"]:.2f}%'

def refresh(a,t,pool,missing):
    global choices,snapshot,last_ok,session_number
    last_ok=t
    eq=totals(a)[0]
    b=init_bank(a,t)
    session_number=len(b['past'])+1
    bank,sessions=bank_report(a)
    daily=a.setdefault('daily',{})
    daily[day(t)]=eq
    history='\n'.join(f'{d} UTC • {v:.4f}' for d,v in list(daily.items())[-14:])
    def change(n):
        prior=day(t-86400*n)
        keys=[k for k in daily if k<=prior]
        if not keys: return eq-a.get('inflow',100.)
        k=max(keys)
        return eq-daily[k]-sum(x['cents'] for x in b['deposits'] if x['session']==session_number and day(x['at'])>k)/100
    profit=f"Изменение капитала USDT • сегодня {eq-a['base']:+.4f} • 7 дней {change(7):+.4f} • 30 дней {change(30):+.4f} • всего {eq-a.get('inflow',100.):+.4f}"
    trades='\n'.join(f"{day(p['closed'])} {p['symbol']} {p['why']} {p['net']:+.4f}" for p in a['trades'][-10:])
    risk='1× • ≤10% на вход • до 3 позиций • плановый риск ≤0.5%, без гэпов и funding • стоп дня −2% UTC • 3 потери → 6 ч'
    choices={'/profit':profit,'/history':history,'/trades':trades or 'Пока нет закрытых сделок','/stats':stats(a),'/risk':risk}
    feed='WS + REST' if t-ws_seen<15 else 'REST'
    choices['/bank']=bank+'\nСессии • последние 30\n'+sessions
    choices['ledger']=[datetime.fromtimestamp(x['at'],timezone.utc).strftime('%d.%m.%y %H:%M')+f" №{x['session']} • {x['kind']} +{x['cents']/100:.2f}" for x in reversed(b['deposits'])]
    snapshot=(
        status(a,t)
        + f"\n\n📡 СВЯЗЬ: {feed} • ожидают входа (пул H1): {len(pool)}"
        + f"\n📈 {stats(a)}"
        + f"\n💵 {profit}"
        + f"\n\n{bank}"
        + f"\n\n🤖 {auto_msg}"
    )
    if missing: snapshot+='\n⚠️ Нет цены '+','.join(missing)+' • новые входы заблокированы'

# Поток котировок только для открытых позиций. Из свечей цены выходов не берём.
def stream():
    global ws_seen
    try: import websocket
    except ImportError:
        logging.warning('Нет websocket-client, используется REST')
        return
    while True:
        symbols=watched
        if not symbols:
            time.sleep(1)
            continue
        ws=None
        try:
            ws=websocket.create_connection('wss://stream.bybit.com/v5/public/linear',timeout=8)
            ws.send(json.dumps(dict(op='subscribe',args=['tickers.'+s for s in symbols])))
            ping=time.monotonic()
            while watched==symbols:
                if time.monotonic()-ping>18:
                    ws.send('{"op":"ping"}')
                    ping=time.monotonic()
                j=json.loads(ws.recv())
                d=j.get('data') or {}
                if not d.get('bid1Price'): continue
                t=float(j['ts'])/1000
                bid=float(d['bid1Price'])
                if bid>0 and math.isfinite(bid) and abs(time.time()-t)<10:
                    try:
                        feeds.put_nowait((t,d['symbol'],bid))
                    except queue.Full:
                        # Drop this tick rather than tearing down a healthy WebSocket.
                        continue
                    ws_seen=t
        except Exception:
            time.sleep(3)
        finally:
            if ws:
                try: ws.close()
                except Exception: pass

def drain(a,t):
    events=[]
    while not feeds.empty():
        tick,s,bid=feeds.get_nowait()
        p=a['positions'].get(s)
        if tick>t:
            feeds.put_nowait((tick,s,bid))
            break
        if p and tick>p.get('updated',p['at']):
            events+=update(a,p,(bid,bid,p['mark'],p['rate'],p['due']),tick)
    return events

def next_run(t):
    start=int(t//86400)*86400
    for d in (start,start+86400):
        for h in ([7,22] if datetime.fromtimestamp(d,timezone.utc).weekday()==6 else [7]):
            if d+h*3600>t: return d+h*3600

def supervisor():
    global auto_msg
    while True:
        now=time.time()
        due=read(RUN,{}).get('next_retrain_ts',next_run(now))
        if not RUN.exists(): save({'next_retrain_ts':due},RUN)
        auto_msg='AUTO • наблюдение • следующий тест '+datetime.fromtimestamp(due,timezone.utc).strftime('%d.%m %H:%M UTC')
        if due<=now:
            auto_msg='AUTO • идёт тест 5% / 7%, правила счёта фиксированы'
            save({'next_retrain_ts':next_run(now)},RUN)
            try:
                with (ROOT/'backtest_v26.log').open('a') as log:
                    subprocess.run([sys.executable,str(Path(__file__).resolve()),'--mode','backtest',
                '--days','180','--pairs','50'],
               stdout=log,stderr=log,timeout=14400,check=True)
                publish(read(BT,{})['report'])
            except Exception:
                publish('Тест не завершён, см. backtest_v26.log. Параметры не изменены.')
        time.sleep(15)

def main():
    global market,watched
    a=load()
    init_bank(a,time.time())
    recipients()
    save(a)
    if TOKEN and allowed:
        for fn in (sender,polling): threading.Thread(target=fn,daemon=True).start()
    else: print('Без Telegram • нет токена или адресата')
    if mode=='auto': threading.Thread(target=supervisor,daemon=True).start()
    watched=tuple(a['positions'])
    threading.Thread(target=stream,daemon=True).start()
    publish('🧪 v26 • виртуальный счёт загружен. Ожидание Bybit…')
    requested=notice=warning=checkpoint=0
    pool={}
    while True:
        try:
            t,prices,symbols=quotes()
            if t<=a['tick']: raise ValueError('Повторная котировка')
        except Exception as exc:
            events=drain(a,time.time())
            if events:
                save(a)
                publish('\n'.join(events)+'\n⚠️ REST недоступен, баланс по последним данным')
            if time.time()-warning>120:
                publish('⚠️ Нет свежих цен Bybit • '+type(exc).__name__+' • входы остановлены')
                warning=time.time()
            time.sleep(4)
            continue
        hour=int(t//3600)*3600
        events=drain(a,t)
        if a['tick'] and t-a['tick']>30 and a['positions']:
            a['gaps']+=1
            events.append('⚠️ Разрыв данных. Возможны пропуски стопов и funding.')
        a['tick']=t
        if day(t)!=a['day']: protect(a,t)
        missing=set(a['positions'])-prices.keys()
        for s,p in list(a['positions'].items()):
            if s in prices: events+=update(a,p,prices[s],t)
        events+=check_capital(a,prices,t)
        before=a['blocked']
        protect(a,t)
        old_number=len(a['bank']['past'])
        a,bank_events=apply_order(a,t,prices)
        events+=bank_events
        if len(a['bank']['past'])!=old_number:
            pool={}
            requested=hour
            market='Новый тест, ожидаю следующую H1'
            a['skip_hour']=hour
        if requested!=hour:
            pool={}
            if t-hour>=5:
                requested=hour
                market='Сканирование закрытых H1…'
                threading.Thread(target=scan,args=(symbols,hour),daemon=True).start()
            else: market='Ожидаю новую H1'
        while not scans.empty():
            h,candidates,msg=scans.get()
            if h==hour:
                pool,market=candidates,msg
                if t-hour<3600:
                    alerts=[f"{s} {z['entry']:.8g}" for s,z in pool.items() if s not in watched and a['seen'].get(s)!=z['ts']]
                    if alerts: events.append('🎯 Сетап LONG • окно до :30 UTC • '+', '.join(alerts[:6]))
        if t>=hour+3600 or a.get('skip_hour')==hour: pool={}
        if not missing:
            for s,z in sorted(list(pool.items()),key=lambda x:-x[1]['vol_ratio']):
                if s not in prices or a['seen'].get(s)==z['ts']:
                    pool.pop(s)
                    continue
                event=enter(a,s,z,prices[s],t)
                if event:
                    events.append(event)
                    pool.pop(s)
                    break
        protect(a,t)
        if not before and a['blocked']: events.append('⏸ Дневной лимит достигнут')
        watched=tuple(a['positions'])
        refresh(a,t,pool,missing)
        if events or a["positions"] or t-checkpoint>=60 or not checkpoint:
            save(a)
            checkpoint=t
        if not notice: save({"pid":os.getpid(),"at":t},ROOT/"ready_v26.json")
        if events or t-notice>=7200:
            publish('\n'.join(events+[report()]))
            notice=t
        time.sleep(3)

# H1 replay: следующая свеча, один возможный вход на открытии.
# Для LONG используем консервативный путь O-L-H-C: если одна свеча
# касается и стопа, и цели, сначала учитывается low/стоп. Это не реконструкция
# реального пути цены, а намеренно неблагоприятное допущение без intrabar data.
# TP/partial TP исполняются по уровням лимитов; стопы — по наблюдаемой цене
# (с учетом SLIP), поэтому гэп/проскальзывание не маскируются.
def replay(bars,signals,start,end,tp):
    a=fresh(start)
    def quote(v): return (v*.9998,v*1.0002,v,0.,0)
    for h in range(start,end,3600):
        protect(a,h)
        for s,z in sorted(signals.get(h,[]),key=lambda x:-x[1]['vol_ratio']):
            if enter(a,s,z,quote(bars[s][h][0]),h,tp): break
        for i,dt in enumerate((0,1200,2400,3599)):
            for s,p in list(a['positions'].items()):
                update(a,p,quote(bars[s][h][i]),h+dt)
            protect(a,h+dt)
    return a

def backtest(days,pairs):
    stamp,_,symbols=quotes()
    end=int(stamp//3600)*3600
    start=end-days*86400
    split=start+int(days*24*.7)*3600
    bars,signals,rs={},{},{}
    for s in ['BTCUSDT']+symbols[:pairs]:
        try:
            rows=[]
            cursor=end*1000-1
            while cursor>=(start-220*3600)*1000:
                _,part=public('kline',symbol=s,interval='60',end=cursor,limit=1000)
                if not part: break
                rows.extend(part)
                nxt=int(part[-1][0])-1
                if nxt>=cursor: raise ValueError()
                cursor=nxt
                time.sleep(.5)
            d=pd.DataFrame([list(map(float,x[:6])) for x in reversed(rows)],
                columns=['start','open','high','low','close','volume'])
            if len(d)<days*24+100 or d.start.iloc[-1]!=(end-3600)*1000 or not d.start.diff().dropna().eq(3600000).all():
                raise ValueError('incomplete')
            if s=='BTCUSDT':
                btc=btc_guard_series(d)
                continue
            d=prepare(d,P)
            rs[s]=pd.Series(d.rsi.values,index=d.start.values)
            bars[s]={int(x.start/1000):(x.open,x.low,x.high,x.close) for x in d.tail(days*24).itertuples()}
            for i in np.flatnonzero((d.vol_ratio>=1)&(d.rsi.between(40,80))&(d.adx.between(10,60))):
                if i>=len(d)-1 or i<len(d)-days*24-1: continue
                z=setup_at(d,int(i),P)
                if z and passes_filters(z,P) and d.low.iloc[i-2:i+1].min()<=z['sweep_level']:
                    signals.setdefault(z['ts']//1000+3600,[]).append((s,z))
        except Exception as exc:
            if s=='BTCUSDT': raise
            print('skip',s,type(exc).__name__,flush=True)
    if len(rs)<20: raise ValueError('Недостаточно полных историй (минимум 20)')
    breadth,_=breadth_guard_series(rs)
    for h in list(signals):
        k=(h-3600)*1000
        if not (btc.get(k,False) and breadth.get(k,False)): del signals[h]
    lines=[f'Тест H1 • {day(end)} • {days} сут • {len(rs)} пар • 70/30 • 100 USDT в каждом окне']
    for tp in (5,7):
        for label,l,r in [('IS',start,split),('OOS',split,end)]:
            a=replay(bars,signals,l,r,tp)
            lines.append(f'{tp}% {label} • {stats(a)} • капитал {totals(a)[0]:.3f} с открытыми')
    lines.append('Приближение O-L-H-C, вход на открытии, текущий топ, без funding. Параметры не менялись.')
    body='\n'.join(lines)
    print(body)
    save(dict(report=body,at=end),BT)

def test():
    t=1797897600
    a=fresh(t)
    z=dict(vol_ratio=1.2,entry=100.,atr=1.,sweep_level=99.,ts=t)
    def quote(v): return (v,v,v,.0001,t+3600)
    assert enter(a,'TEST',z,quote(100),t)
    p=a['positions']['TEST']
    assert p['initial']==10 and totals(a)[4]<=10
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'account.json'
        save(a,path)
        assert load(path)==a
    assert not enter(a,'X',z,quote(100),t+3)
    for v in (103,104,106,111):
        update(a,p,quote(v),t+v)
    assert len(p['legs'])==4 and not a['positions'] and a['wallet']>100
    assert math.isclose(a['wallet'],100+p['net']) and totals(a)[4]>10
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'account.json'
        save(a,path)
        assert load(path)==a
    b=fresh(t)
    assert enter(b,'WIDE',dict(z,sweep_level=95),quote(100),t)
    p=b['positions']['WIDE']
    assert p['initial']<10
    update(b,p,(100,100,100,.001,t+7200),t+3601)
    assert b['funding']<0
    update(b,p,quote(91),t+3602)
    assert p['legs'][0]['fill']<91 and totals(b)[4]<10
    b['wallet']=97
    protect(b,t+4000)
    assert b['blocked'] and not enter(b,'Z',z,quote(100),t+30000)
    protect(b,t+86400)
    assert not b['blocked']
    d=pd.DataFrame(dict(start=np.arange(220)*3600000,open=np.arange(220)+100,
        high=np.arange(220)+102,low=np.arange(220)+98,close=np.arange(220)+100+np.sin(np.arange(220))*2,volume=100))
    setup_at(prepare(d,P),219,P)
    assert len(btc_guard_series(d))==220
    c=fresh(t)
    for i in range(3):
        at=t+1800*i
        assert enter(c,str(i),z,quote(100),at)
    assert not enter(c,'4',z,quote(100),t+7200)
    for p in list(c['positions'].values()):
        update(c,p,quote(96),t+7300)
    assert c['streak']==3 and c['pause']==t+7300+21600
    assert math.isclose(c['wallet'],100+sum(x['net'] for x in c['trades']))
    print(status(a,t))
    print('OK • автономные проверки пройдены')

    a=fresh(t)
    enter(a,'ONE',z,quote(100),t)
    feeds.put((t-1,'ONE',80))
    feeds.put((t+1,'ONE',104))
    events=drain(a,t+2)
    assert a['positions']['ONE']['stage']==2 and any('перенос' in x for x in events)
    feeds.put((t+2,'ONE',99))
    assert 'ВЫХОД' in drain(a,t+3)[0]
    # A target crossed with price improvement must be filled at target, not at bid.
    dtest=fresh(t)
    enter(dtest,'TPTEST',z,quote(100),t)
    pt=dtest['positions']['TPTEST']
    pt['target']=108.75
    update(dtest,pt,quote(111),t+1)
    assert dtest['trades'][0]['legs'][0]['why']=='цель'
    assert math.isclose(dtest['trades'][0]['legs'][0]['fill'],108.75*(1-SLIP),rel_tol=1e-10)

    # Partial profit is also filled at its trigger level, not at an overshooting bid.
    dtest=fresh(t)
    enter(dtest,'PARTTEST',z,quote(100),t)
    pt=dtest['positions']['PARTTEST']
    pt['target']=200.0
    level=pt['entry']+.75*pt['risk']
    update(dtest,pt,quote(level+.05),t+1)
    assert len(pt['legs'])==1
    assert math.isclose(pt['legs'][0]['fill'],level*(1-SLIP),rel_tol=1e-10)

    # If H1 range reaches both stop and target, conservative O-L-H-C hits stop first.
    b=replay({'ONE':{t:(100,95,115,100)}},{t:[('ONE',z)]},t,t+3600,7)
    assert b['trades'][0]['why']=='стоп'
    assert not enter(fresh(t),'BTCUSDT',z,quote(100),t)
    assert next_run(t)>t
    c['wallet']=0.
    assert check_capital(c,{},t) and c['halted']
    assert not enter(c,'NEW',z,quote(100),t+86400)
    assert not check_capital(c,{},t+86400)
    print('V26_OK')

def test_bank():
    global CHAT,ROOT,TOKEN
    import os
    CHAT='123'
    os.environ['TELEGRAM_OWNER_ID']=CHAT
    TOKEN=''
    t=1797897600
    with tempfile.TemporaryDirectory() as td:
        ROOT=Path(td)
        a=fresh(t)
        init_bank(a,t)
        a['wallet']=20
        refresh(a,t,{},set())
        handle('345','restart')
        assert not pending
        handle(CHAT,'restart')
        handle(CHAT,'no:'+pending[CHAT][0])
        assert orders.empty()
        def accept():
            token=pending[CHAT][0]
            handle(CHAT,'yes:'+token)
            handle(CHAT,'yes:'+token)
            assert orders.qsize()==1
        handle(CHAT,'restart')
        accept()
        a,_=apply_order(a,t,{},ROOT/'state')
        refresh(a,t,{},set())
        assert '120.0000' in snapshot and '200.00' in snapshot and '-80.0000' in snapshot
        handle(CHAT,'custom')
        custom_amount(CHAT,'-4')
        assert not pending
        custom_amount(CHAT,'12,50')
        accept()
        a,_=apply_order(a,t,{},ROOT/'state')
        refresh(a,t,{},set())
        assert '132.5000' in snapshot and '212.50' in snapshot and '-80.0000' in snapshot
        assert 'сегодня +0.0000' in choices['/profit']
        assert load(ROOT/'state')==a
        z=dict(vol_ratio=1.2,entry=100.,atr=1.,sweep_level=99.,ts=t)
        q=(100,100,100,0,0)
        assert enter(a,'ONE',z,q,t)
        handle(CHAT,'restart')
        accept()
        a,ev=apply_order(a,t+1,{},ROOT/'state')
        assert not ev and a['positions']
        handle(CHAT,'restart')
        accept()
        a,ev=apply_order(a,t+2,{'ONE':q},ROOT/'state')
        assert 'ВЫХОД' in ev[0] and not a['positions'] and len(a['bank']['past'])==2
        assert a['bank']['past'][-1]['fees']>0
        assert totals(a)[4]==10
        assert a['inflow']==100.0
        assert '+0.0000%' in status(a,t+2)
        assert len(list(ROOT.glob('archive*')))==2
        print('BANK_OK')

def preflight():
    recipients()
    load()
    with tempfile.NamedTemporaryFile(dir=ROOT): pass
    if not owner(): print('ВНИМАНИЕ: для управления взносами задайте TELEGRAM_OWNER_ID личного чата.')
    if not TOKEN or not allowed: raise SystemExit('Нет TELEGRAM_BOT_TOKEN или адресата Telegram')
    tg('getMe')
    t,q,syms=quotes()
    if len(syms)<20: raise ValueError('Мало пар')
    history('BTCUSDT',int(t//3600)*3600)
    print('OK • публичный Bybit, Telegram getMe, запись состояния')

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--mode',choices=('auto','scan','backtest'),default='auto')
    parser.add_argument('--self-test',action='store_true')
    parser.add_argument('--check',action='store_true')
    parser.add_argument('--days',type=int,default=180)
    parser.add_argument('--pairs',type=int,default=100)
    args=parser.parse_args()
    mode=args.mode
    if args.self_test: test(); test_bank()
    elif args.check: preflight()
    elif mode=='backtest':
        if not 3<=args.days<=730 or not 20<=args.pairs<=100: parser.error('days 3–730, pairs 20–100')
        backtest(args.days,args.pairs)
    else:
        lock=socket.socket()
        lock.bind(('127.0.0.1',48261))
        try: main()
        except KeyboardInterrupt: print('Остановлено')

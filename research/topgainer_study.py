"""Gunluk en cok yukselen 20 coin arastirmasi (60 gun, 45 egitim / 15 test).

Sorular:
  A) Hareket yapisi: yukselis ne zaman basliyor, +5%'i gectikten sonra ne kadari kaliyor,
     zirveden ne kadar geri veriyor, ertesi gun ne oluyor?
  B) Gun basinda (00:00 UTC) bilinen ozellikler, o gun top-20'ye girmeyi ne kadar artiriyor?
     (top-20 olan ve olmayan coinler karsilastirilir)
  C) Sadece o ana kadar bilinen veriyle girilen basit stratejiler, %0.15 maliyet dusulerek.

Veri: Binance spot 15m mumlar (data-api.binance.vision). Evren: bugun TRADING olan USDT kripto
coinleri (hisse tokenleri, stable ve kaldiracli tokenler haric). Listeden cikarilan coinler yok
(survivorship), raporda belirtilir. Sadece okuma, emir yok.
"""
import json
import math
import statistics
import time
import urllib.error
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

API = "https://data-api.binance.vision"
OUT = Path("research/results/topgainer")
DAYS = 60
TRAIN_DAYS = 45
LOOKBACK_DAYS = 8
BAR_MS = 15 * 60 * 1000
BARS_PER_DAY = 96
COST = 0.15  # % gidis-donus
MIN_AVG_DAILY_VOL = 1_000_000  # onceki 7 gun ortalama gunluk hacim, USDT
TOP_N = 20
STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "EUR", "BUSD", "USD1", "XUSD", "RLUSD", "PYUSD",
          "EURI", "AEUR", "BFUSD", "USDE", "U", "RWUSD", "USDS", "PAXG", "XAUT", "WBTC", "WBETH", "BNSOL"}


def get(path, params=None):
    url = API + path + ("?" + "&".join(f"{k}={v}" for k, v in params.items()) if params else "")
    for i in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "topgainer-study"}), timeout=60) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (418, 429):
                time.sleep(30 * (i + 1))
                continue
            if i == 5:
                raise
            time.sleep(3 * (i + 1))
        except Exception:
            if i == 5:
                raise
            time.sleep(3 * (i + 1))


def universe():
    info = get("/api/v3/exchangeInfo")
    out = []
    for s in info["symbols"]:
        groups = {g for gs in (s.get("permissionSets") or []) for g in gs}
        b = s["baseAsset"]
        if (s["quoteAsset"] == "USDT" and s["status"] == "TRADING" and s.get("isSpotTradingAllowed")
                and "TRD_GRP_024" in groups and b not in STABLE
                and not b.endswith(("UP", "DOWN", "BULL", "BEAR"))):
            out.append(s["symbol"])
    return sorted(out)


def klines(symbol, start_ms, end_ms):
    rows, t = [], start_ms
    while t < end_ms:
        batch = get("/api/v3/klines", {"symbol": symbol, "interval": "15m", "startTime": t,
                                        "endTime": end_ms, "limit": 1000})
        if not batch:
            break
        rows += batch
        t = batch[-1][0] + BAR_MS
        if len(batch) < 1000:
            break
    # open_time, o, h, l, c, quote_volume
    return {r[0]: (float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[7])) for r in rows}


def pct(a, b):
    return (b / a - 1) * 100 if a else None


def stats(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return {"n": 0}
    gp = sum(x for x in xs if x > 0)
    gl = -sum(x for x in xs if x <= 0)
    return {"n": len(xs), "mean": round(statistics.mean(xs), 3), "median": round(statistics.median(xs), 3),
            "win_pct": round(100 * sum(x > 0 for x in xs) / len(xs), 1),
            "pf": round(gp / gl, 2) if gl else None, "sum": round(sum(xs), 1)}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    today0 = datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
    first_day = today0 - timedelta(days=DAYS)
    start = first_day - timedelta(days=LOOKBACK_DAYS)
    start_ms, end_ms = int(start.timestamp() * 1000), int(now.timestamp() * 1000)
    syms = universe()
    if "BTCUSDT" not in syms:
        syms.append("BTCUSDT")
    print("universe", len(syms), flush=True)
    data = {}

    def load(sym):
        try:
            data[sym] = klines(sym, start_ms, end_ms)
        except Exception as e:
            print("fail", sym, e, flush=True)

    with ThreadPoolExecutor(6) as ex:
        for i, _ in enumerate(ex.map(load, syms)):
            if i % 50 == 0:
                print("loaded", i, flush=True)
    print("symbols with data", len(data), flush=True)

    day_starts = [int((first_day + timedelta(days=d)).timestamp() * 1000) for d in range(DAYS)]
    day_ms = 86400000

    def day_bars(sym, d0):
        k = data.get(sym, {})
        bars = [k.get(d0 + i * BAR_MS) for i in range(BARS_PER_DAY)]
        return bars if all(bars) else None

    def daily_vol(sym, d0):
        b = day_bars(sym, d0)
        return sum(x[4] for x in b) if b else None

    btc_day = {}
    for d0 in [day_starts[0] - day_ms * i for i in range(LOOKBACK_DAYS, 0, -1)] + day_starts:
        b = day_bars("BTCUSDT", d0)
        btc_day[d0] = pct(b[0][0], b[-1][3]) if b else None

    # ---------- per coin-day records ----------
    recs = []
    for di, d0 in enumerate(day_starts):
        split = "train" if di < TRAIN_DAYS else "test"
        dayrows = []
        for sym in data:
            if sym == "BTCUSDT":
                continue
            bars = day_bars(sym, d0)
            if not bars:
                continue
            prev = [day_bars(sym, d0 - day_ms * i) for i in range(1, 8)]
            if not all(prev):
                continue
            prev_vols = [sum(x[4] for x in p) for p in prev]
            avg_vol = statistics.mean(prev_vols)
            if avg_vol < MIN_AVG_DAILY_VOL:
                continue
            o, c = bars[0][0], bars[-1][3]
            hi = max(x[1] for x in bars)
            p1 = prev[0]
            prev_close = p1[-1][3]
            close7 = prev[-1][0][0]
            hi7 = max(x[1] for p in prev for x in p)
            lo7 = min(x[2] for p in prev for x in p)
            rng3 = (max(x[1] for p in prev[:3] for x in p) - min(x[2] for p in prev[:3] for x in p)) / prev_close * 100
            rng7 = (hi7 - lo7) / prev_close * 100
            bar_vol_avg = statistics.mean(x[4] for p in prev for x in p)
            nxt = day_bars(sym, d0 + day_ms)
            r = {"day": datetime.fromtimestamp(d0 / 1000, timezone.utc).date().isoformat(), "split": split,
                 "symbol": sym, "ret_day": pct(o, c), "max_up": pct(o, hi),
                 "next_day": pct(nxt[0][0], nxt[-1][3]) if nxt else None,
                 # gun basinda bilinen ozellikler
                 "f_ret_1d": pct(p1[0][0], prev_close), "f_ret_7d": pct(close7, prev_close),
                 "f_vol_ratio_1d": prev_vols[0] / statistics.mean(prev_vols[1:]) if statistics.mean(prev_vols[1:]) else None,
                 "f_range3_over_range7": rng3 / rng7 if rng7 else None,
                 "f_dist_hi7": pct(hi7, prev_close), "f_avg_vol_musd": avg_vol / 1e6,
                 "f_btc_1d": btc_day.get(d0 - day_ms),
                 "_bars": bars, "_bar_vol_avg": bar_vol_avg, "_d0": d0}
            dayrows.append(r)
        dayrows.sort(key=lambda r: r["ret_day"], reverse=True)
        n = len(dayrows)
        breadth = sum(r["f_ret_1d"] > 0 for r in dayrows) / n if n else None
        for rank, r in enumerate(dayrows):
            r["rank"] = rank + 1
            r["top20"] = rank < TOP_N
            r["n_universe"] = n
            r["f_breadth_1d"] = breadth
        recs += dayrows
    print("coin-days", len(recs), flush=True)

    # ---------- A) hareket yapisi ----------
    top = [r for r in recs if r["top20"]]
    struct = []
    for r in top:
        bars, o = r["_bars"], r["_bars"][0][0]
        cum = [pct(o, b[3]) for b in bars]
        t5 = next((i for i, x in enumerate(cum) if x >= 5), None)
        half = next((i for i, x in enumerate(cum) if x >= r["ret_day"] / 2), None) if r["ret_day"] > 0 else None
        best_bar = max(range(len(bars)), key=lambda i: pct(bars[i][0], bars[i][3]))
        after5 = pct(bars[t5 + 1][0], bars[-1][3]) if t5 is not None and t5 + 1 < len(bars) else None
        struct.append({"ret_day": r["ret_day"], "max_up": r["max_up"],
                       "giveback": r["max_up"] - r["ret_day"],
                       "best_bar_share": pct(bars[best_bar][0], bars[best_bar][3]) / r["ret_day"] if r["ret_day"] > 0 else None,
                       "hour_half_reached": half / 4 if half is not None else None,
                       "crossed5": t5 is not None, "hour_crossed5": t5 / 4 if t5 is not None else None,
                       "remaining_after5_net": after5 - COST if after5 is not None else None,
                       "next_day": r["next_day"], "split": r["split"]})
    hours = defaultdict(int)
    for s in struct:
        if s["hour_half_reached"] is not None:
            hours[int(s["hour_half_reached"])] += 1
    A = {"top20_ret_day": stats([s["ret_day"] for s in struct]),
         "max_up": stats([s["max_up"] for s in struct]),
         "giveback_from_peak": stats([s["giveback"] for s in struct]),
         "best_15m_bar_share_of_day_gain": stats([s["best_bar_share"] for s in struct]),
         "share_crossed_plus5": round(100 * sum(s["crossed5"] for s in struct) / len(struct), 1),
         "hour_crossed_plus5": stats([s["hour_crossed5"] for s in struct]),
         "buy_after_cross5_hold_to_close_net": stats([s["remaining_after5_net"] for s in struct]),
         "half_gain_reached_by_utc_hour": dict(sorted(hours.items())),
         "next_day_ret_top20": {sp: stats([s["next_day"] for s in struct if s["split"] == sp]) for sp in ("train", "test")},
         "next_day_ret_all": {sp: stats([r["next_day"] for r in recs if r["split"] == sp]) for sp in ("train", "test")}}

    # ---------- B) gun basi ozellikler: lift ----------
    feats = [k for k in recs[0] if k.startswith("f_")]
    B = {}
    for f in feats:
        tr = sorted(r[f] for r in recs if r["split"] == "train" and r[f] is not None)
        if len(tr) < 50:
            continue
        cuts = [tr[int(len(tr) * q)] for q in (0.2, 0.4, 0.6, 0.8)]

        def bucket(x):
            return sum(x > c for c in cuts)
        res = {}
        for sp in ("train", "test"):
            rows = [r for r in recs if r["split"] == sp and r[f] is not None]
            base = sum(r["top20"] for r in rows) / len(rows)
            res[sp] = []
            for b in range(5):
                rb = [r for r in rows if bucket(r[f]) == b]
                if rb:
                    hit = sum(r["top20"] for r in rb) / len(rb)
                    res[sp].append({"bucket": b, "n": len(rb), "top20_rate_pct": round(100 * hit, 2),
                                    "lift": round(hit / base, 2), "mean_ret_day": round(statistics.mean(r["ret_day"] for r in rb), 3)})
        B[f] = {"cuts_train": [round(c, 4) for c in cuts], **res}

    # ---------- C) stratejiler (yalniz gecmis veri ile giris) ----------
    def sim_intraday(r, i_entry, exit_rule):
        bars = r["_bars"]
        entry = bars[i_entry][0]
        peak = entry
        for j in range(i_entry, len(bars)):
            o, h, l, c, _ = bars[j]
            if exit_rule[0] == "trail":
                stop = peak * (1 - exit_rule[1] / 100)
                if l <= stop:
                    return pct(entry, min(stop, o)) - COST
                peak = max(peak, h)
                if (j - i_entry + 1) >= exit_rule[2] * 4:
                    return pct(entry, c) - COST
            elif exit_rule[0] == "tpsl":
                sl, tp = entry * (1 - exit_rule[2] / 100), entry * (1 + exit_rule[1] / 100)
                if l <= sl:
                    return pct(entry, min(sl, o)) - COST
                if h >= tp:
                    return pct(entry, max(tp, o)) - COST
                if (j - i_entry + 1) >= exit_rule[3] * 4:
                    return pct(entry, c) - COST
            elif exit_rule[0] == "hold" and (j - i_entry + 1) >= exit_rule[1] * 4:
                return pct(entry, c) - COST
        return pct(entry, bars[-1][3]) - COST  # gun sonu

    exits = {"eod": ("hold", 99), "hold4h": ("hold", 4), "trail3_max8h": ("trail", 3, 8),
             "trail5_max8h": ("trail", 5, 8), "tp6_sl3_max8h": ("tpsl", 6, 3, 8)}
    C = {}
    trades_out = []

    def add(name, split, ret, extra=None):
        C.setdefault(name, {"train": [], "test": []})[split].append(ret)
        if extra is not None:
            trades_out.append({"strategy": name, "split": split, "net": round(ret, 4), **extra})

    by_day = defaultdict(list)
    for r in recs:
        by_day[r["day"]].append(r)
    days_sorted = sorted(by_day)
    for di, day in enumerate(days_sorted):
        rows = by_day[day]
        # S1: dunun top20'si bugun gun basinda alinir
        if di > 0:
            ytop = {r["symbol"] for r in by_day[days_sorted[di - 1]] if r["top20"]}
            for r in rows:
                if r["symbol"] in ytop:
                    for en, ex in exits.items():
                        add(f"S1_yesterday_top20__{en}", r["split"], sim_intraday(r, 0, ex))
            # kontrol: ayni gun tum evren gun basi alim
            for r in rows:
                add("CTRL_all_coins__eod", r["split"], sim_intraday(r, 0, exits["eod"]))
        # S2/S3: gun ici esik gecisi (+X% gun acilisindan) ve hacim teyidi, sonraki mumda giris
        for r in rows:
            bars, o = r["_bars"], r["_bars"][0][0]
            for X in (3, 5, 8):
                for vmult in (0, 3):
                    for i in range(len(bars) - 1):
                        if pct(o, bars[i][3]) >= X:
                            if vmult and bars[i][4] < vmult * r["_bar_vol_avg"]:
                                break  # ilk gecis anindaki karar; hacim yoksa o gun girilmez
                            for en, ex in exits.items():
                                ret = sim_intraday(r, i + 1, ex)
                                tag = f"S2_cross{X}{'_vol' + str(vmult) + 'x' if vmult else ''}__{en}"
                                add(tag, r["split"], ret, {"day": day, "symbol": r["symbol"], "hour": i / 4,
                                                          "top20": r["top20"]} if en == "trail3_max8h" else None)
                            break
            # S4: 1 saatlik hacim patlamasi + 1 saatte +2%
            for i in range(4, len(bars) - 1):
                v1h = sum(b[4] for b in bars[i - 3:i + 1])
                if v1h >= 4 * 4 * r["_bar_vol_avg"] and pct(bars[i - 3][0], bars[i][3]) >= 2:
                    for en, ex in exits.items():
                        add(f"S4_vol4x_1h_up2__{en}", r["split"], sim_intraday(r, i + 1, ex))
                    break
    Cs = {k: {sp: stats(v[sp]) for sp in ("train", "test")} for k, v in C.items()}

    # filtre ekli S2 (egitimde B'den gelen en iyi iki ozellik): BTC dun pozitif / breadth > 0.5
    btcpos = defaultdict(lambda: {"train": [], "test": []})
    for t in trades_out:
        r = next((x for x in by_day[t["day"]] if x["symbol"] == t["symbol"]), None)
        if r is None:
            continue
        if (r["f_btc_1d"] or 0) > 0:
            btcpos[t["strategy"] + "+btc1d_pos"][t["split"]].append(t["net"])
        if (r["f_breadth_1d"] or 0) > 0.5:
            btcpos[t["strategy"] + "+breadth_gt50"][t["split"]].append(t["net"])
    for k, v in btcpos.items():
        Cs[k] = {sp: stats(v[sp]) for sp in ("train", "test")}

    meta = {"generated_utc": now.isoformat(), "days": DAYS, "train_days": TRAIN_DAYS,
            "first_day": days_sorted[0], "last_day": days_sorted[-1],
            "train_range": [days_sorted[0], days_sorted[TRAIN_DAYS - 1]],
            "test_range": [days_sorted[TRAIN_DAYS], days_sorted[-1]],
            "universe_symbols": len(data) - 1, "coin_days": len(recs),
            "min_avg_daily_vol_usdt": MIN_AVG_DAILY_VOL, "cost_pct": COST, "bar": "15m",
            "btc_daily": {datetime.fromtimestamp(k / 1000, timezone.utc).date().isoformat(): (round(v, 2) if v is not None else None)
                          for k, v in btc_day.items() if k >= day_starts[0]}}
    top_list = [{k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items() if not k.startswith("_")}
                for r in recs if r["top20"]]
    (OUT / "summary.json").write_text(json.dumps({"meta": meta, "A_structure": A, "B_features": B,
                                                   "C_strategies": Cs}, indent=1))
    (OUT / "top20_events.json").write_text(json.dumps(top_list))
    (OUT / "s2_trades.json").write_text(json.dumps(trades_out))
    print(json.dumps({"meta": {k: v for k, v in meta.items() if k != "btc_daily"}, "A": A}, indent=1))
    best = sorted(((k, v) for k, v in Cs.items() if v["train"].get("n", 0) >= 30),
                  key=lambda kv: kv[1]["train"].get("mean", -99), reverse=True)[:25]
    for k, v in best:
        print(k, v)


if __name__ == "__main__":
    main()

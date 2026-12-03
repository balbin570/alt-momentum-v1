"""TOP20 scalp sinyallerinde limit emir (maker) giris/cikis hesap tutar mi?

Her sinyal icin Binance aggTrades (tek tek gerceklesen islemler) cekilir ve ayni giris anindan
farkli emir tipleri simule edilir:
  TAKER : giris ask'ten (paper kaydindaki fiyat), TP/SL/sure cikisi bid'den.
  MAKER : giris = o anki bid'e limit alis; ancak bid'in ALTINDA bir islem gerceklesirse dolmus sayilir
          (kuyruk onceligi icin temkinli). TP = limit satis, TP fiyatinin USTUNDE islem gerekirse dolar.
          SL ve sure cikisi piyasa emriyle (bid).
Ucret senaryolari (tek yon %): VIP0+BNB 0.075/0.075; maker sifir 0/0.075.
Sadece okuma, emir yok.
"""
import json
import statistics
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

API = "https://data-api.binance.vision"
RECORDS = "https://alt-momentum-v1.onrender.com/paper-records"
OUT = Path("research/results/scalp_maker")


def get(url):
    for i in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "scalp-study"}), timeout=90) as r:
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
            time.sleep(5 * (i + 1))


def agg_trades(sym, t0, t1):
    out, start = [], t0
    while start < t1:
        batch = get(f"{API}/api/v3/aggTrades?symbol={sym}&startTime={start}&endTime={t1}&limit=1000")
        if not batch:
            break
        out += [(b["T"], float(b["p"])) for b in batch]
        if len(batch) < 1000:
            break
        start = batch[-1]["T"] + 1
    return out


def stats(xs):
    if not xs:
        return {"n": 0}
    gp = sum(x for x in xs if x > 0)
    gl = -sum(x for x in xs if x <= 0)
    return {"n": len(xs), "mean": round(statistics.mean(xs), 4), "median": round(statistics.median(xs), 4),
            "win_pct": round(100 * sum(x > 0 for x in xs) / len(xs), 1),
            "pf": round(gp / gl, 2) if gl else None, "sum": round(sum(xs), 2)}


def simulate(trades, t0, ask, spread_pct, mode, tp, sl, hold_min, wait_s, fee_maker, fee_taker):
    """Getiri % (net) ya da None (giris dolmadi)."""
    half = spread_pct / 100
    bid0 = ask * (1 - half)
    end = t0 + hold_min * 60000
    if mode == "taker":
        entry, t_fill, fee_in = ask, t0, fee_taker
    else:
        limit = bid0
        fill = next((t for t, p in trades if t0 < t <= t0 + wait_s * 1000 and p < limit), None)
        if fill is None:
            return None
        entry, t_fill, fee_in = limit, fill, fee_maker
        end = t_fill + hold_min * 60000
    tp_px, sl_px = entry * (1 + tp / 100), entry * (1 - sl / 100)
    last = None
    for t, p in trades:
        if t <= t_fill:
            continue
        if t > end:
            break
        last = p
        bid = p * (1 - half / 2)  # son islem ~ orta fiyat varsayimi; bid = orta - yarim spread
        if mode == "maker" and p > tp_px:
            return (tp_px / entry - 1) * 100 - fee_in - fee_maker
        if mode == "taker" and bid >= tp_px:
            return (bid / entry - 1) * 100 - fee_in - fee_taker
        if bid <= sl_px:
            return (bid / entry - 1) * 100 - fee_in - fee_taker
    if last is None:
        return None
    return (last * (1 - half / 2) / entry - 1) * 100 - fee_in - fee_taker


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    recs = []
    for off in range(0, 20000, 500):
        d = get(f"{RECORDS}?limit=500&offset={off}")
        recs += d["trades"]
        if off + 500 >= d["total"]:
            break
    info = get(f"{API}/api/v3/exchangeInfo")
    crypto = {s["symbol"] for s in info["symbols"]
              if "TRD_GRP_024" in {g for gs in (s.get("permissionSets") or []) for g in gs}}
    sig = {}
    for t in recs:
        if str(t.get("variant", "")).startswith("TOP20_SCALP") and t.get("entry_ms") and t.get("entry_price") \
                and t.get("symbol") in crypto and t.get("spread_pct") is not None:
            sig.setdefault((t["symbol"], t["entry_ms"] // 60000), t)
    sig = sorted(sig.values(), key=lambda t: t["entry_ms"])
    print("signals", len(sig), flush=True)
    tape = {}

    def load(t):
        try:
            tape[(t["symbol"], t["entry_ms"])] = agg_trades(t["symbol"], t["entry_ms"], t["entry_ms"] + 13 * 60000)
        except Exception as e:
            print("fail", t["symbol"], e, flush=True)
    with ThreadPoolExecutor(5) as ex:
        list(ex.map(load, sig))
    print("tapes", len(tape), flush=True)

    fees = {"vip0_bnb": (0.075, 0.075), "maker_zero": (0.0, 0.075)}
    grid = [(tp, sl, h) for tp in (0.3, 0.4, 0.6, 1.0) for sl in (0.25, 0.5, 1.0) for h in (4, 10)]
    half_idx = len(sig) // 2
    results = {}
    fills = {}
    for fname, (fm, ft) in fees.items():
        for mode, waits in (("taker", (0,)), ("maker", (30, 60, 120))):
            for w in waits:
                for tp, sl, h in grid:
                    key = f"{fname}|{mode}{'_wait' + str(w) + 's' if mode == 'maker' else ''}|tp{tp}_sl{sl}_{h}m"
                    a, b, missed = [], [], 0
                    for i, t in enumerate(sig):
                        tr = tape.get((t["symbol"], t["entry_ms"]))
                        if not tr:
                            continue
                        r = simulate(tr, t["entry_ms"], t["entry_price"], t["spread_pct"], mode, tp, sl, h, w, fm, ft)
                        if r is None:
                            missed += 1
                            continue
                        (a if i < half_idx else b).append(r)
                    results[key] = {"first_half": stats(a), "second_half": stats(b), "all": stats(a + b),
                                    "not_filled": missed}
                    if mode == "maker":
                        fills[f"wait{w}s"] = round(100 * (len(a) + len(b)) / max(1, len(a) + len(b) + missed), 1)
    # dolan / dolmayan maker girislerinde fiyat ne yapti (ters secim kontrolu)
    adverse = {"filled": [], "not_filled": []}
    for t in sig:
        tr = tape.get((t["symbol"], t["entry_ms"]))
        if not tr:
            continue
        bid0 = t["entry_price"] * (1 - t["spread_pct"] / 100)
        filled = any(t["entry_ms"] < x <= t["entry_ms"] + 60000 and p < bid0 for x, p in tr)
        after = [p for x, p in tr if t["entry_ms"] + 4 * 60000 <= x <= t["entry_ms"] + 4 * 60000 + 30000]
        if after:
            adverse["filled" if filled else "not_filled"].append((after[0] / t["entry_price"] - 1) * 100)
    summary = {"signals": len(sig), "tapes": len(tape), "maker_fill_rate_pct": fills,
               "price_change_4m_after_entry_pct": {k: stats(v) for k, v in adverse.items()},
               "spread_pct": stats([t["spread_pct"] for t in sig]),
               "date_range": [sig[0]["entry_utc"], sig[-1]["entry_utc"]] if sig else None,
               "results": results}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1))
    best = sorted(results.items(), key=lambda kv: kv[1]["all"].get("mean", -99), reverse=True)[:30]
    print(json.dumps({k: v for k, v in summary.items() if k != "results"}, indent=1))
    for k, v in best:
        print(k, v["all"], "| H1", v["first_half"].get("mean"), "H2", v["second_half"].get("mean"), "miss", v["not_filled"])


if __name__ == "__main__":
    main()

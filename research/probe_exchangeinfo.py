import json,urllib.request
from pathlib import Path
def get(u):
    with urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"probe"}),timeout=60) as r:return json.loads(r.read())
info=get("https://data-api.binance.vision/api/v3/exchangeInfo")
want={"ANTBUSDT","QNTBUSDT","KORUBUSDT","AAPLBUSDT","NEARUSDT","YBUSDT","BNBUSDT","ARBUSDT","STRKUSDT","ZECUSDT"}
out={s["symbol"]:s for s in info["symbols"] if s["symbol"] in want}
usdt=[s for s in info["symbols"] if s["quoteAsset"]=="USDT" and s["status"]=="TRADING"]
keys=set();[keys.update(s.keys()) for s in usdt]
summary={}
for k in sorted(keys):
    vals={}
    for s in usdt:
        v=json.dumps(s.get(k),sort_keys=True)[:200];vals[v]=vals.get(v,0)+1
    if len(vals)<=12:summary[k]=vals
Path("research/results").mkdir(parents=True,exist_ok=True)
Path("research/results/probe.json").write_text(json.dumps({"samples":out,"field_value_counts":summary,"n_usdt":len(usdt)},indent=1))
print(json.dumps(summary,indent=1)[:20000])
for k,v in out.items():print(k,json.dumps({x:v.get(x) for x in v if x not in("filters",)})[:1500])

import json,urllib.request
def get(u):
    with urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"probe"}),timeout=60) as r:return json.loads(r.read())
info=get("https://data-api.binance.vision/api/v3/exchangeInfo")
usdt=[s for s in info["symbols"] if s["quoteAsset"]=="USDT" and s["status"]=="TRADING"]
from collections import Counter
grp=Counter()
for s in usdt:
    for g in set(sum(s.get("permissionSets",[]),[])):grp[g]+=1
print("N",len(usdt));print("group counts (non-universal):",{g:c for g,c in sorted(grp.items()) if c<len(usdt)})
for g in ("TRD_GRP_024","TRD_GRP_025","TRD_GRP_066","TRD_GRP_080"):
    miss=sorted(s["baseAsset"] for s in usdt if g not in set(sum(s.get("permissionSets",[]),[])))
    print(g,"MISSING",len(miss),miss)
print("PREC2",sorted(s["baseAsset"] for s in usdt if s["baseAssetPrecision"]!=8))

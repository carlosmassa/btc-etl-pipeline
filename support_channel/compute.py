"""Compute everything the chart needs and save to results.npz / results.json."""
import json
import numpy as np
import pandas as pd
from btcdata import load, days_since_genesis, GENESIS
import bandproc as bp

bp.BLOCK = 90

closes, live_date, live_px, live_low = load()
idx = closes.index
D = days_since_genesis(idx)
x, y = np.log10(D), np.log10(closes.values)
n = len(y)
iT = n - 1
T = idx[-1]

# ---- long-run channel (all data to the chart date) ----
a, b = bp.ols(x, y)
res = y - (a + b * x)
QS = [1, 5, 50, 75, 95, 99]
qoff = {q: float(np.quantile(res, q / 100)) for q in QS}
pct_last = float((res < res[-1]).mean() * 100)

# ---- green: restated from the chart-date close ----
o = bp.Origin(x, y, iT, seed=0)
H = np.arange(0, 1827)
green = np.array([o.levels(h, np.log10(D[-1] + h), (0.01, 0.05)) for h in H])  # log10
green_dates = T + pd.to_timedelta(H, unit="D")

# ---- origins: weekly (for drawing purple) and monthly on the 4th (record/backtest) ----
pos = {d: i for i, d in enumerate(idx)}
weekly = [d for d in pd.date_range(end=T, start="2013-01-01", freq="7D")]
monthly = [d for d in pd.date_range("2013-01-01", T, freq="MS") + pd.Timedelta(days=3)]
origins = sorted(set(weekly) | set(monthly) | {T - pd.Timedelta(days=365)})
store = {}
for k, d in enumerate(origins):
    i = pos[d]
    ob = bp.Origin(x, y, i, seed=i)
    out = {}
    for h in (365, 730, 1095, 1461):
        out[h] = ob.levels(h, np.log10(D[i] + h), (0.01, 0.05))
    store[d] = out
    if k % 100 == 0:
        print(k, len(origins), d.date(), flush=True)

# purple: 1% to 5% stated one year ahead, plotted at the target date
p_dates = [d + pd.Timedelta(days=365) for d in weekly]
purple = np.array([store[d][365] for d in weekly])
today_stated = store[T - pd.Timedelta(days=365)][365]

# record of monthly statements one year ahead (targets up to and including the chart date)
rec = {}
for h in (365, 730, 1095, 1461):
    below5 = below1 = cnt = 0
    first = None
    for d in monthly:
        tgt = d + pd.Timedelta(days=h)
        if tgt > T or tgt < pd.Timestamp("2014-01-01"):
            continue
        l1, l5 = store[d][h]
        yt = y[pos[tgt]]
        cnt += 1
        below5 += yt < l5
        below1 += yt < l1
        first = first or tgt
    rec[h] = dict(n=cnt, below5=int(below5), below1=int(below1), first=str(first.date()))
# the chart-date statement on its own
rec_today = dict(below5=bool(y[-1] < today_stated[1]), below1=bool(y[-1] < today_stated[0]))

# table horizons
TH = {"Today": 0, "3 mo": 91, "6 mo": 182, "1 yr": 365, "2 yr": 730, "3 yr": 1095, "4 yr": 1461, "5 yr": 1826}
table = {}
for q in [99, 95, 75, 50]:
    table[f"{q}"] = [float(10 ** (a + b * np.log10(D[-1] + h) + qoff[q])) for h in TH.values()]
table["s5"] = [float(10 ** today_stated[1])] + [float(10 ** green[h, 1]) for h in list(TH.values())[1:]]
table["s1"] = [float(10 ** today_stated[0])] + [float(10 ** green[h, 0]) for h in list(TH.values())[1:]]

meta = dict(
    a=a, b=b, qoff=qoff, pct_last=pct_last, n=n, T=str(T.date()), last_close=float(closes.iloc[-1]),
    live_date=str(live_date.date()), live_px=float(live_px), live_low=float(live_low),
    table=table, cols=list(TH.keys()), rec=rec, rec_today=rec_today,
    today_stated=[float(10 ** v) for v in today_stated],
)
json.dump(meta, open("results.json", "w"), indent=1, default=float)
np.savez("results.npz", green=green, green_dates=green_dates.values.astype("datetime64[D]"),
         purple=purple, p_dates=np.array(p_dates, dtype="datetime64[D]"))
print(json.dumps({k: meta[k] for k in ["table", "rec", "rec_today", "pct_last"]}, indent=1, default=float))

"""Render the BTC/USD Power Law Probability Channel chart (2380 x 1513 px)."""
import json
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.patches import Rectangle, Patch
from matplotlib.lines import Line2D
from btcdata import load, days_since_genesis, GENESIS

FONT = "Open Sans"
plt.rcParams["font.family"] = FONT
plt.rcParams["text.parse_math"] = False
W, Hpx = 2380, 1513
DPI = 100
PT = 72 / DPI  # px -> pt

BG = "#161a21"
GRID = "#2b313b"
AX = "#4a515c"
TXT = "#e8eaee"
SUB = "#a3a9b3"
FOOT = "#9aa0aa"
RED = "#7c3b42"
BLUE_BAND = "#1e3451"
MED = "#3b8eea"
DASH = "#c9ccd2"
PURP_F, PURP_E = "#7c68c6", "#9a88e0"
GREEN_F, GREEN_E = "#0e6e57", "#1fb58a"

m = json.load(open("results.json"))
r = np.load("results.npz")
closes, live_date, live_px, live_low = load()
T = pd.Timestamp(m["T"])
a, b, qoff = m["a"], m["b"], {int(k): v for k, v in m["qoff"].items()}

fig = plt.figure(figsize=(W / DPI, Hpx / DPI), dpi=DPI, facecolor=BG)


def fx(px):
    return px / W


def fy(py):
    return 1 - py / Hpx


def text(px, py, s, size, color=TXT, **kw):
    kw.setdefault("zorder", 12)
    fig.text(fx(px), fy(py), s, fontsize=size * PT, color=color, va="center", **kw)


# ---------------- title ----------------
text(108, 52, "BTC/USD Power Law Probability Channel, with the support restated", 34, TXT)
text(108, 100, "The channel shows where the daily close has sat relative to the power-law trend since 2010. "
     "Its lower lines were broken in November 2026, so the support here is no longer a channel line:", 23.6, SUB)
text(108, 128, "it is the Band Process’s own 1% to 5% zone for the close, as stated a year ahead of each date "
     "(purple) and as restated from the last close (green).", 23.6, SUB)

# ---------------- main axes ----------------
L, R, TOP, BOT = 148, 2278, 212, 1202
ax = fig.add_axes([fx(L), fy(BOT), fx(R - L), (BOT - TOP) / Hpx])
ax.set_facecolor(BG)
x0, x1 = pd.Timestamp("2010-06-30"), pd.Timestamp("2032-01-04")
ax.set_xlim(x0, x1)
ax.set_yscale("log")
ax.set_ylim(10 ** (-1 - 61 / 119), 10 ** (6 + 93 / 119))

dates = pd.date_range(x0, x1, freq="7D")
ld = np.log10(days_since_genesis(dates))


def band(q):
    return 10 ** (a + b * ld + qoff[q])


ax.fill_between(dates, band(95), band(99), color=RED, lw=0, zorder=1)
ax.fill_between(dates, band(75), band(95), color=BLUE_BAND, lw=0, zorder=1)
ax.plot(dates, band(50), color=MED, lw=3, zorder=4)
for q in (5, 1):
    ax.plot(dates, band(q), color=DASH, lw=1.3, ls=(0, (5, 4)), alpha=0.85, zorder=3)

pdts = pd.to_datetime(r["p_dates"])
pur = 10 ** r["purple"]
past = pdts <= T
ax.fill_between(pdts[past], pur[past, 0], pur[past, 1], color=PURP_F, alpha=0.85, lw=0, zorder=5)
for k in (0, 1):
    ax.plot(pdts[past], pur[past, k], color=PURP_E, lw=1.0, zorder=5)

gd = pd.to_datetime(r["green_dates"])
gr = 10 ** r["green"]
ax.fill_between(gd, gr[:, 0], gr[:, 1], color=GREEN_F, lw=0, zorder=5)
for k in (0, 1):
    ax.plot(gd, gr[:, k], color=GREEN_E, lw=1.6, zorder=6)

ax.plot(closes.index, closes.values, color="white", lw=1.6, zorder=7)
ax.plot([T], [closes.iloc[-1]], "o", ms=13, mfc="white", mec=BG, mew=2, zorder=9)

for yv in 10.0 ** np.arange(-1, 7):
    ax.axhline(yv, color=GRID, lw=1.6, zorder=0)
for yr in (2015, 2020, 2025, 2030):
    ax.axvline(pd.Timestamp(f"{yr}-01-01"), color=GRID, lw=1.6, zorder=0)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
for s in ("left", "bottom"):
    ax.spines[s].set_color(AX)
    ax.spines[s].set_linewidth(1.6)
ax.set_yticks(10.0 ** np.arange(-1, 7))
ax.set_yticklabels(["$0.10", "$1", "$10", "$100", "$1k", "$10k", "$100k", "$1M"])
ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
ax.set_xticks([pd.Timestamp(f"{y}-01-01") for y in (2015, 2020, 2025, 2030)])
ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
ax.tick_params(colors=SUB, labelsize=24 * PT, length=0, pad=14)
for lab in ax.get_xticklabels() + ax.get_yticklabels():
    lab.set_color(SUB)

# right-edge band labels (pixel rows as in the original)
for q, py in ((99, 227), (95, 263), (75, 308), (50, 337)):
    text(2292, py, f"{q}%", 21, SUB)

# ---------------- table panel (opaque, over the main chart) ----------------
panel = Rectangle((fx(1188), fy(1158)), fx(2278 - 1188), (1158 - 672) / Hpx, transform=fig.transFigure,
                  color=BG, zorder=10)
fig.add_artist(panel)

cols = m["cols"]
rows = [("99%", "99", "#7d3a41", False), ("95%", "95", "#4b2a34", False), ("75%", "75", "#1e3452", False),
        ("50% median", "50", "#2c5c96", True), ("Support 5%", "s5", "#126b56", False),
        ("Support 1%", "s1", "#0e463b", False)]
cx0, cw, rh = 1416, 106.3, 57.2
text(1204, 700, "Projection", 22, SUB)
for j, cname in enumerate(cols):
    sym = "†" if cname == "5 yr" else ""
    fig.text(fx(cx0 + (j + 0.5) * cw), fy(700), cname + sym, fontsize=22 * PT, color=SUB, ha="center",
             va="center", zorder=12)


def money(v):
    if v >= 1e6:
        return f"${v / 1e6:.2f}M"
    if v >= 1e5:
        return f"${v / 1e3:.0f}k"
    if v >= 1e4:
        return f"${v / 1e3:.1f}k"
    return f"${v / 1e3:.2f}k"


def money_table(v):
    # original style: 3 significant figures, $XXXk below 1M, $X.XXM above
    if v >= 1e6:
        return f"${v / 1e6:.2f}M"
    if v >= 1e5:
        return f"${v / 1e3:.0f}k"
    return f"${v / 1e3:.1f}k"


for i, (label, key, col, bold) in enumerate(rows):
    yc = 757 + i * rh
    fig.text(fx(1204), fy(yc), label, fontsize=22 * PT, color=TXT, va="center",
             fontweight="normal", zorder=12)
    fig.add_artist(Rectangle((fx(cx0), fy(yc + rh / 2 - 4)), fx(cw * 8), (rh - 8) / Hpx,
                             transform=fig.transFigure, color=col, zorder=11, lw=0))
    for j, v in enumerate(m["table"][key]):
        s = money_table(v) + ("‡" if key in ("s5", "s1") and j == 0 else "")
        fig.text(fx(cx0 + (j + 0.5) * cw), fy(yc), s, fontsize=22 * PT, color=TXT, ha="center",
                 va="center", zorder=12)

lc = m["last_close"]
fig.text(fx(1204), fy(1100), f"99% to 50%: the long-run channel. Support rows: the model’s 5% and 1% levels "
         f"as restated from the {T.day} {T:%b %Y} close.", fontsize=18.5 * PT, color=SUB, va="center", zorder=12)
fig.text(fx(1204), fy(1133), f"‡ As stated a year ago for today; broken: close ${lc:,.0f}, low on "
         f"{pd.Timestamp(m['live_date']).day} {pd.Timestamp(m['live_date']):%b} ${m['live_low'] / 1e3:.1f}k.   "
         f"† Beyond the tested four-year horizon.", fontsize=18.5 * PT, color=SUB, va="center", zorder=12)

# ---------------- inset ----------------
IL, IR, IT_, IB = 706, 1164, 871, 1152
fig.add_artist(Rectangle((fx(IL - 75), fy(IB + 40)), fx(IR - IL + 90), (IB - IT_ + 80) / Hpx,
                         transform=fig.transFigure, color=BG, zorder=10))
ia = fig.add_axes([fx(IL), fy(IB), fx(IR - IL), (IB - IT_) / Hpx], zorder=11)
ia.set_facecolor(BG)
i0, i1 = pd.Timestamp("2025-07-02"), pd.Timestamp("2028-07-02")
ia.set_xlim(i0, i1)
ia.set_yscale("log")
ia.set_ylim(2e5 / 10 ** (-20 / 246) / 1.0, 2e4 / 10 ** (15 / 246))
ia.set_ylim(2e4 / 10 ** (15 / 246), 2e5 * 10 ** (20 / 246))
idates = pd.date_range(i0, i1, freq="2D")
ild = np.log10(days_since_genesis(idates))
iband = lambda q: 10 ** (a + b * ild + qoff[q])
ia.fill_between(idates, iband(75), iband(95), color=BLUE_BAND, lw=0)
ia.plot(idates, iband(50), color=MED, lw=3)
for q in (5, 1):
    ia.plot(idates, iband(q), color=DASH, lw=1.3, ls=(0, (5, 4)), alpha=0.85)
sel = (pdts >= i0)
ps, pf = sel & past, sel & ~past
ps_idx = np.where(ps)[0]
ps_idx = np.append(ps_idx, ps_idx[-1] + 1)  # join to the future part
ia.fill_between(pdts[ps], pur[ps, 0], pur[ps, 1], color=PURP_F, alpha=0.85, lw=0)
for k in (0, 1):
    ia.plot(pdts[ps], pur[ps, k], color=PURP_E, lw=1.0)
fut = np.where(pf)[0]
fut = np.insert(fut, 0, fut[0] - 1)
ia.fill_between(pdts[fut], pur[fut, 0], pur[fut, 1], color=PURP_F, alpha=0.32, lw=0)
for k in (0, 1):
    ia.plot(pdts[fut], pur[fut, k], color=PURP_E, lw=1.4, ls=(0, (4, 3)))
ia.fill_between(gd, gr[:, 0], gr[:, 1], color=GREEN_F, lw=0)
for k in (0, 1):
    ia.plot(gd, gr[:, k], color=GREEN_E, lw=1.6)
cc = closes[closes.index >= i0]
ia.plot(cc.index, cc.values, color="white", lw=1.6, zorder=7)
ld_ = pd.Timestamp(m["live_date"])
ia.plot([T, ld_], [closes.iloc[-1], m["live_low"]], color="white", lw=1.6, zorder=7)
ia.plot([T], [closes.iloc[-1]], "o", ms=10, mfc="white", mec=BG, mew=1.5, zorder=9)
ia.plot([ld_], [m["live_low"]], "o", ms=10, mfc=BG, mec="white", mew=2.2, zorder=9)
ia.annotate(f"low {ld_.day} {ld_:%b}: ${m['live_low'] / 1e3:.1f}k", xy=(ld_, m["live_low"]),
            xytext=(pd.Timestamp("2025-07-24"), 2e4 * 10 ** (10 / 246)), color=TXT, fontsize=19 * PT,
            va="center", arrowprops=dict(arrowstyle="-", color=SUB, lw=1.2, shrinkA=0, shrinkB=6,
                                         relpos=(1.0, 0.5)))
for s in ("top", "right"):
    ia.spines[s].set_visible(False)
for s in ("left", "bottom"):
    ia.spines[s].set_color(AX)
    ia.spines[s].set_linewidth(1.4)
ia.set_yticks([2e4, 5e4, 1e5, 2e5])
ia.set_yticklabels(["$20k", "$50k", "$100k", "$200k"])
ia.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
ia.set_xticks([pd.Timestamp(f"{y}-01-01") for y in (2026, 2027, 2028)])
ia.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
ia.tick_params(colors=SUB, labelsize=19 * PT, length=0, pad=6)
for lab in ia.get_xticklabels() + ia.get_yticklabels():
    lab.set_color(SUB)
fig.text(fx(IL), fy(852), "Close-up, mid-2025 to mid-2028", fontsize=21 * PT, color=SUB, va="center", zorder=12)

# ---------------- legend ----------------
def leg_line(px, py, color, ls="-", lw=3):
    fig.add_artist(Line2D([fx(px), fx(px + 46)], [fy(py), fy(py)], transform=fig.transFigure, color=color,
                          lw=lw, ls=ls))


def leg_patch(px, py, color, edge=None, alpha=1.0):
    fig.add_artist(Rectangle((fx(px), fy(py + 8)), fx(44), 16 / Hpx, transform=fig.transFigure, color=color,
                             alpha=alpha, lw=0))
    if edge:
        for dy in (-8, 8):
            fig.add_artist(Line2D([fx(px), fx(px + 44)], [fy(py + dy), fy(py + dy)], transform=fig.transFigure,
                                  color=edge, lw=1.6))


LS = 24
leg_line(115, 1305, "white", lw=2.2); text(178, 1305, "BTC/USD daily close", LS, TXT)
leg_line(115, 1341, MED, lw=3.5); text(178, 1341, "50% band (median)", LS, TXT)
leg_patch(428, 1305, RED); text(490, 1305, "95% to 99% band", LS, TXT)
leg_patch(428, 1341, BLUE_BAND); text(490, 1341, "75% to 95% band", LS, TXT)
leg_line(717, 1305, DASH, ls=(0, (3, 3)), lw=1.6); text(779, 1305, "Long-run 5% and 1% lines (broken)", LS, TXT)
leg_patch(717, 1341, PURP_F, PURP_E, 0.9); text(779, 1341, "Support stated one year ahead: 1% to 5% level", LS, TXT)
leg_patch(1315, 1305, GREEN_F, GREEN_E); text(1377, 1305, f"Support restated from the {T.day} {T:%b %Y} close: "
                                              f"1% to 5% level", LS, TXT)

# ---------------- footer ----------------
med_today = m["table"]["50"][0]
below = (1 - lc / med_today) * 100
rec = m["rec"]["365"]
n_prior = rec["n"] - 1  # excludes the chart-date statement itself
b5 = rec["below5"] - int(m["rec_today"]["below5"])
b1 = rec["below1"] - int(m["rec_today"]["below1"])
yr = T + pd.DateOffset(years=1)
s1y, s5y = m["table"]["s1"][3], m["table"]["s5"][3]
FS = 18.8
text(108, 1427, f"Chart date {T.day} {T:%B %Y} ({m['n']:,} daily closes). Latest close ${lc:,.0f}: {below:.0f}% below "
     f"the median band (${med_today / 1e3:.0f}k), band percentile {m['pct_last']:.1f}%. Live {ld_.day} {ld_:%b} "
     f"20:55 UTC: ${m['live_px']:,.0f}, low ${m['live_low'] / 1e3:.1f}k. Support a year from now "
     f"({yr.day} {yr:%b %Y}): ${s1y / 1e3:.1f}k to ${s5y / 1e3:.1f}k.", FS, FOOT)
text(108, 1450, f"Record of the support stated a year ahead, {rec['n']} dated statements since 2014: close below the "
     f"5% level {b5} times, below the 1% level {b1} times, then the December 2026 close broke both. "
     f"The restated 1% level bottoms about three months out.", FS, FOOT)
text(108, 1473, "0.1% and 99.9% bands are not drawn: too few independent swings to estimate them. "
     "Model-conditional statistics, not a forecast or advice. Chart format after Carles Massa’s "
     "quantile-channel charts.", FS, FOOT)

fig.savefig("btc_power_law_channel.png", dpi=DPI, facecolor=BG)
print("saved")

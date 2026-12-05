"""Render the BTC/USD Power Law Probability Channel chart with Plotly (2380 x 1513 px).

Run compute.py first (it writes results.json / results.npz), then:
    python plot_plotly.py
Writes btc_power_law_channel_plotly.html (interactive) and, if kaleido is installed,
btc_power_law_channel_plotly.png.

Everything is placed in pixel coordinates of the 2380 x 1513 canvas, converted to Plotly's
"paper" fractions, so the layout matches the original chart.
"""
import json
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from btcdata import load, days_since_genesis

W, H = 2380, 1513
FONT = "Open Sans"

BG = "#161a21"
GRID = "#2b313b"
AX = "#4a515c"
TXT = "#e8eaee"
SUB = "#a3a9b3"
FOOT = "#9aa0aa"
RED = "#7c3b42"
BLUE_BAND = "#1e3451"
MED = "#3b8eea"
DASH = "rgba(201,204,210,0.85)"
PURP_F, PURP_E = "rgba(124,104,198,0.85)", "#9a88e0"
PURP_FUT = "rgba(124,104,198,0.32)"
GREEN_F, GREEN_E = "#0e6e57", "#1fb58a"
PX = 100 / 72  # matplotlib point -> pixel at 100 dpi, keeps line weights identical
DASHSTYLE = "9px,7px"
LIVE_TIME = "20:55 UTC"  # time the live 5 Dec price was taken

# ------------------------------------------------------------------ data
m = json.load(open("results.json"))
r = np.load("results.npz")
closes, live_date, live_px, live_low = load()
T = pd.Timestamp(m["T"])
a, b = m["a"], m["b"]
qoff = {int(k): v for k, v in m["qoff"].items()}
pdts = pd.to_datetime(r["p_dates"])
pur = 10 ** r["purple"]
past = pdts <= T
gd = pd.to_datetime(r["green_dates"])
gr = 10 ** r["green"]
ld_ = pd.Timestamp(m["live_date"])
lc = m["last_close"]


def band(dates, q):
    return 10 ** (a + b * np.log10(days_since_genesis(dates)) + qoff[q])


# ------------------------------------------------------------------ pixel helpers
def fx(px):
    return px / W


def fy(py):
    return 1 - py / H


annotations, shapes = [], []


def text(px, py, s, size, color=TXT, anchor="left", **kw):
    annotations.append(dict(x=fx(px), y=fy(py), xref="paper", yref="paper", text=s, showarrow=False,
                            xanchor=anchor, yanchor="middle", font=dict(family=FONT, size=size, color=color), **kw))


def rect(px0, py0, px1, py1, color, layer="above", line=None):
    shapes.append(dict(type="rect", xref="paper", yref="paper", x0=fx(px0), x1=fx(px1), y0=fy(py1), y1=fy(py0),
                       fillcolor=color, line=line or dict(width=0), layer=layer))


def hline(px0, px1, py, color, width, dash=None, layer="above"):
    shapes.append(dict(type="line", xref="paper", yref="paper", x0=fx(px0), x1=fx(px1), y0=fy(py), y1=fy(py),
                       line=dict(color=color, width=width * PX, dash=dash), layer=layer))


def vline(px, py0, py1, color, width, layer="below"):
    shapes.append(dict(type="line", xref="paper", yref="paper", x0=fx(px), x1=fx(px), y0=fy(py0), y1=fy(py1),
                       line=dict(color=color, width=width * PX), layer=layer))


def area(x, lo, hi, fill, xa="x", ya="y", name=None, hover=None):
    """Closed polygon between two curves (Plotly's equivalent of fill_between)."""
    x = pd.DatetimeIndex(x)
    xs = np.concatenate([x.values, x.values[::-1]])
    ys = np.concatenate([hi, lo[::-1]])
    return go.Scatter(x=xs, y=ys, fill="toself", fillcolor=fill, line=dict(width=0), mode="lines",
                      xaxis=xa, yaxis=ya, hoverinfo="skip", showlegend=False, name=name)


def line(x, y, color, width, xa="x", ya="y", dash=None, name=None, hover=False):
    return go.Scatter(x=x, y=y, mode="lines", line=dict(color=color, width=width * PX, dash=dash), xaxis=xa, yaxis=ya,
                      showlegend=False, name=name,
                      hovertemplate="%{x|%d %b %Y}<br>%{y:$,.0f}<extra>" + (name or "") + "</extra>" if hover
                      else None, hoverinfo=None if hover else "skip")


# ------------------------------------------------------------------ geometry (pixels in the 2380 x 1513 canvas)
L, R, TOP, BOT = 148, 2278, 212, 1202            # main plot area
IL, IR, IT, IB = 706, 1164, 871, 1152            # inset plot area
INSET_HOLE = (631, 831, 1179, 1192)              # area kept clear of main grid lines
TABLE_HOLE = (1188, 672, 2278, 1158)
x0, x1 = pd.Timestamp("2010-06-30"), pd.Timestamp("2032-01-04")
YLO, YHI = -1 - 61 / 119, 6 + 93 / 119           # log10 price range of the main plot
i0, i1 = pd.Timestamp("2025-07-02"), pd.Timestamp("2028-07-02")
IYLO, IYHI = np.log10(2e4) - 15 / 246, np.log10(2e5) + 20 / 246

traces = []

# ------------------------------------------------------------------ main chart
dates = pd.date_range(x0, x1, freq="7D")
traces += [
    area(dates, band(dates, 95), band(dates, 99), RED),
    area(dates, band(dates, 75), band(dates, 95), BLUE_BAND),
    line(dates, band(dates, 5), DASH, 1.3, dash=DASHSTYLE, name="Long-run 5%", hover=True),
    line(dates, band(dates, 1), DASH, 1.3, dash=DASHSTYLE, name="Long-run 1%", hover=True),
    line(dates, band(dates, 50), MED, 3, name="Median", hover=True),
    area(pdts[past], pur[past, 0], pur[past, 1], PURP_F),
    line(pdts[past], pur[past, 0], PURP_E, 1.0, name="Stated 1%", hover=True),
    line(pdts[past], pur[past, 1], PURP_E, 1.0, name="Stated 5%", hover=True),
    area(gd, gr[:, 0], gr[:, 1], GREEN_F),
    line(gd, gr[:, 0], GREEN_E, 1.6, name="Restated 1%", hover=True),
    line(gd, gr[:, 1], GREEN_E, 1.6, name="Restated 5%", hover=True),
    line(closes.index, closes.values, "white", 1.6, name="Close", hover=True),
    go.Scatter(x=[T], y=[lc], mode="markers", marker=dict(size=13 * PX, color="white", line=dict(color=BG, width=2 * PX)),
               showlegend=False, hoverinfo="skip"),
]

# grid as shapes, broken where the inset and the table panel sit
def px_x(ts):
    return L + (ts - x0) / (x1 - x0) * (R - L)


def px_y(logv):
    return BOT - (logv - YLO) / (YHI - YLO) * (BOT - TOP)


for k in range(-1, 7):
    py = px_y(k)
    segs = [(L, R)]
    for hx0, hy0, hx1, hy1 in (INSET_HOLE, TABLE_HOLE):
        if hy0 <= py <= hy1:
            segs = [s for seg in segs for s in ((seg[0], min(seg[1], hx0)), (max(seg[0], hx1), seg[1])) if s[1] > s[0]]
    for s0, s1 in segs:
        hline(s0, s1, py, GRID, 1.6, layer="below")
for yr in (2015, 2020, 2025, 2030):
    px = px_x(pd.Timestamp(f"{yr}-01-01"))
    segs = [(TOP, BOT)]
    for hx0, hy0, hx1, hy1 in (INSET_HOLE, TABLE_HOLE):
        if hx0 <= px <= hx1:
            segs = [s for seg in segs for s in ((seg[0], min(seg[1], hy0)), (max(seg[0], hy1), seg[1])) if s[1] > s[0]]
    for s0, s1 in segs:
        vline(px, s0, s1, GRID, 1.6)

for q, py in ((99, 227), (95, 263), (75, 308), (50, 337)):
    text(2292, py, f"{q}%", 21, SUB)

# ------------------------------------------------------------------ inset
idates = pd.date_range(i0, i1, freq="2D")
sel = pdts >= i0
ps = sel & past
fut = np.where(sel & ~past)[0]
fut = np.insert(fut, 0, fut[0] - 1)  # join the future part to the last past statement
cc = closes[closes.index >= i0]
traces += [
    area(idates, band(idates, 75), band(idates, 95), BLUE_BAND, "x2", "y2"),
    line(idates, band(idates, 50), MED, 3, "x2", "y2", name="Median", hover=True),
    line(idates, band(idates, 5), DASH, 1.3, "x2", "y2", dash=DASHSTYLE, name="Long-run 5%", hover=True),
    line(idates, band(idates, 1), DASH, 1.3, "x2", "y2", dash=DASHSTYLE, name="Long-run 1%", hover=True),
    area(pdts[ps], pur[ps, 0], pur[ps, 1], PURP_F, "x2", "y2"),
    line(pdts[ps], pur[ps, 0], PURP_E, 1.0, "x2", "y2", name="Stated 1%", hover=True),
    line(pdts[ps], pur[ps, 1], PURP_E, 1.0, "x2", "y2", name="Stated 5%", hover=True),
    area(pdts[fut], pur[fut, 0], pur[fut, 1], PURP_FUT, "x2", "y2"),
    line(pdts[fut], pur[fut, 0], PURP_E, 1.4, "x2", "y2", dash="8px,6px", name="Stated 1%", hover=True),
    line(pdts[fut], pur[fut, 1], PURP_E, 1.4, "x2", "y2", dash="8px,6px", name="Stated 5%", hover=True),
    area(gd, gr[:, 0], gr[:, 1], GREEN_F, "x2", "y2"),
    line(gd, gr[:, 0], GREEN_E, 1.6, "x2", "y2", name="Restated 1%", hover=True),
    line(gd, gr[:, 1], GREEN_E, 1.6, "x2", "y2", name="Restated 5%", hover=True),
    line(cc.index, cc.values, "white", 1.6, "x2", "y2", name="Close", hover=True),
    line([T, ld_], [lc, m["live_low"]], "white", 1.6, "x2", "y2"),
    go.Scatter(x=[T], y=[lc], mode="markers", xaxis="x2", yaxis="y2", showlegend=False, hoverinfo="skip",
               marker=dict(size=10 * PX, color="white", line=dict(color=BG, width=1.5 * PX))),
    go.Scatter(x=[ld_], y=[m["live_low"]], mode="markers", xaxis="x2", yaxis="y2", showlegend=False,
               hoverinfo="skip", marker=dict(size=10 * PX, color=BG, line=dict(color="white", width=2.2 * PX))),
]
# leader line + label for the 5 Dec low (annotation coordinates on log axes are log10 values)
annotations.append(dict(x=ld_, y=np.log10(m["live_low"]), xref="x2", yref="y2",
                        ax=pd.Timestamp("2026-02-10"), ay=np.log10(2e4) + 10 / 246, axref="x2", ayref="y2",
                        text=f"low {ld_.day} {ld_:%b}: ${m['live_low'] / 1e3:.1f}k", showarrow=True, arrowhead=0,
                        arrowwidth=1.2 * PX, arrowcolor=SUB, standoff=6, font=dict(family=FONT, size=19, color=TXT)))
text(IL, 852, "Close-up, mid-2025 to mid-2028", 21, SUB)

# ------------------------------------------------------------------ table
cols = m["cols"]
rows = [("99%", "99", "#7d3a41"), ("95%", "95", "#4b2a34"), ("75%", "75", "#1e3452"),
        ("50% median", "50", "#2c5c96"), ("Support 5%", "s5", "#126b56"), ("Support 1%", "s1", "#0e463b")]
cx0, cw, rh = 1416, 106.3, 57.2


def money_table(v):
    if v >= 1e6:
        return f"${v / 1e6:.2f}M"
    if v >= 1e5:
        return f"${v / 1e3:.0f}k"
    return f"${v / 1e3:.1f}k"


text(1204, 700, "Projection", 22, SUB)
for j, cname in enumerate(cols):
    text(cx0 + (j + 0.5) * cw, 700, cname + ("†" if cname == "5 yr" else ""), 22, SUB, anchor="center")
for i, (label, key, col) in enumerate(rows):
    yc = 757 + i * rh
    text(1204, yc, label, 22, TXT)
    rect(cx0, yc - rh / 2 + 4, cx0 + cw * 8, yc + rh / 2 - 4, col)
    for j, v in enumerate(m["table"][key]):
        s = money_table(v) + ("‡" if key in ("s5", "s1") and j == 0 else "")
        text(cx0 + (j + 0.5) * cw, yc, s, 22, TXT, anchor="center")
text(1204, 1100, f"99% to 50%: the long-run channel. Support rows: the model’s 5% and 1% levels as restated "
     f"from the {T.day} {T:%b %Y} close.", 18.5, SUB)
text(1204, 1133, f"‡ As stated a year ago for today; broken: close ${lc:,.0f}, low on {ld_.day} {ld_:%b} "
     f"${m['live_low'] / 1e3:.1f}k.&nbsp;&nbsp;&nbsp;† Beyond the tested four-year horizon.", 18.5, SUB)

# ------------------------------------------------------------------ title
text(108, 52, "BTC/USD Power Law Probability Channel, with the support restated", 34, TXT)
text(108, 100, "The channel shows where the daily close has sat relative to the power-law trend since 2010. "
     "Its lower lines were broken in November 2026, so the support here is no longer a channel line:", 23.6, SUB)
text(108, 128, "it is the Band Process’s own 1% to 5% zone for the close, as stated a year ahead of each date "
     "(purple) and as restated from the last close (green).", 23.6, SUB)

# ------------------------------------------------------------------ legend (drawn by hand, as in the original)
def leg_line(px, py, color, width=3, dash=None):
    hline(px, px + 46, py, color, width, dash)


def leg_patch(px, py, color, edge=None):
    rect(px, py - 8, px + 44, py + 8, color)
    if edge:
        for dy in (-8, 8):
            hline(px, px + 44, py + dy, edge, 1.6)


LS = 24
leg_line(115, 1305, "white", 2.2); text(178, 1305, "BTC/USD daily close", LS)
leg_line(115, 1341, MED, 3.5); text(178, 1341, "50% band (median)", LS)
leg_patch(428, 1305, RED); text(490, 1305, "95% to 99% band", LS)
leg_patch(428, 1341, BLUE_BAND); text(490, 1341, "75% to 95% band", LS)
leg_line(717, 1305, DASH, 1.6, "7px,7px"); text(779, 1305, "Long-run 5% and 1% lines (broken)", LS)
leg_patch(717, 1341, PURP_F, PURP_E); text(779, 1341, "Support stated one year ahead: 1% to 5% level", LS)
leg_patch(1315, 1305, GREEN_F, GREEN_E)
text(1377, 1305, f"Support restated from the {T.day} {T:%b %Y} close: 1% to 5% level", LS)

# ------------------------------------------------------------------ footer
med_today = m["table"]["50"][0]
below = (1 - lc / med_today) * 100
rec = m["rec"]["365"]
b5 = rec["below5"] - int(m["rec_today"]["below5"])
b1 = rec["below1"] - int(m["rec_today"]["below1"])
yr = T + pd.DateOffset(years=1)
s1y, s5y = m["table"]["s1"][3], m["table"]["s5"][3]
FS = 18.8
text(108, 1427, f"Chart date {T.day} {T:%B %Y} ({m['n']:,} daily closes). Latest close ${lc:,.0f}: {below:.0f}% below "
     f"the median band (${med_today / 1e3:.0f}k), band percentile {m['pct_last']:.1f}%. Live {ld_.day} {ld_:%b} "
     f"{LIVE_TIME}: ${m['live_px']:,.0f}, low ${m['live_low'] / 1e3:.1f}k. Support a year from now "
     f"({yr.day} {yr:%b %Y}): ${s1y / 1e3:.1f}k to ${s5y / 1e3:.1f}k.", FS, FOOT)
text(108, 1450, f"Record of the support stated a year ahead, {rec['n']} dated statements since 2014: close below the "
     f"5% level {b5} times, below the 1% level {b1} times, then the December 2026 close broke both. "
     f"The restated 1% level bottoms about three months out.", FS, FOOT)
text(108, 1473, "0.1% and 99.9% bands are not drawn: too few independent swings to estimate them. "
     "Model-conditional statistics, not a forecast or advice. Chart format after Carles Massa’s "
     "quantile-channel charts.", FS, FOOT)

# ------------------------------------------------------------------ layout
axis_common = dict(showgrid=False, zeroline=False, showline=True, linecolor=AX, ticks="",
                   tickfont=dict(family=FONT, color=SUB))
fig = go.Figure(traces)
fig.update_layout(
    width=W, height=H, margin=dict(l=0, r=0, t=0, b=0), paper_bgcolor=BG, plot_bgcolor="rgba(0,0,0,0)",
    font=dict(family=FONT, color=TXT), showlegend=False, hovermode="closest",
    hoverlabel=dict(bgcolor="#222833", bordercolor=AX, font=dict(family=FONT, color=TXT, size=15)),
    xaxis=dict(axis_common, domain=[fx(L), fx(R)], anchor="y", type="date", range=[x0, x1], linewidth=1.6 * PX,
               tickvals=[pd.Timestamp(f"{y}-01-01") for y in (2015, 2020, 2025, 2030)],
               ticktext=["2015", "2020", "2025", "2030"], tickfont_size=24, ticklabelstandoff=14),
    yaxis=dict(axis_common, domain=[fy(BOT), fy(TOP)], anchor="x", type="log", range=[YLO, YHI], linewidth=1.6 * PX,
               tickvals=10.0 ** np.arange(-1, 7),
               ticktext=["$0.10", "$1", "$10", "$100", "$1k", "$10k", "$100k", "$1M"],
               tickfont_size=24, ticklabelstandoff=14),
    xaxis2=dict(axis_common, domain=[fx(IL), fx(IR)], anchor="y2", type="date", range=[i0, i1], linewidth=1.4 * PX,
                tickvals=[pd.Timestamp(f"{y}-01-01") for y in (2026, 2027, 2028)],
                ticktext=["2026", "2027", "2028"], tickfont_size=19, ticklabelstandoff=6),
    yaxis2=dict(axis_common, domain=[fy(IB), fy(IT)], anchor="x2", type="log", range=[IYLO, IYHI], linewidth=1.4 * PX,
                tickvals=[2e4, 5e4, 1e5, 2e5], ticktext=["$20k", "$50k", "$100k", "$200k"], tickfont_size=19,
                ticklabelstandoff=6),
    shapes=shapes, annotations=annotations,
)

if __name__ == "__main__":
    fig.write_html("btc_power_law_channel_plotly.html", include_plotlyjs="cdn",
                   config=dict(displaylogo=False, toImageButtonOptions=dict(width=W, height=H, scale=1)))
    try:
        fig.write_image("btc_power_law_channel_plotly.png", width=W, height=H, scale=1)
        print("wrote html + png")
    except Exception as e:  # kaleido / Chrome missing
        print("wrote html; png export skipped:", e)

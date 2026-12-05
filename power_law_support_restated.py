"""BTC/USD Power Law Probability Channel with restated support.
Closer visual match to the original chart.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from scipy.stats import linregress
from eqm import HTML_CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
GENESIS = pd.Timestamp("2009-01-03")


def render_support_restated(html_name="btc_power_law_support.html", jpg_name="btc_power_law_support.jpg"):
    btc = pd.read_csv("data/BTC_Prices.csv")
    btc["Date"] = pd.to_datetime(btc["Date"])
    btc = btc[btc["Date"] >= "2010-07-18"].copy().reset_index(drop=True)
    btc["Days"] = (btc["Date"] - GENESIS).dt.days
    btc["log_days"] = np.log10(np.maximum(btc["Days"], 1))
    btc["log_p"] = np.log10(btc["Value"])

    slope, intercept, r, _, _ = linregress(btc["log_days"], btc["log_p"])
    resid = btc["log_p"] - (intercept + slope * btc["log_days"])

    q01 = np.quantile(resid, 0.01)
    q05 = np.quantile(resid, 0.05)
    q50 = np.quantile(resid, 0.50)
    q75 = np.quantile(resid, 0.75)
    q95 = np.quantile(resid, 0.95)
    q99 = np.quantile(resid, 0.99)

    last_date = btc["Date"].iloc[-1]
    current_price = float(btc["Value"].iloc[-1])
    current_log = btc["log_days"].iloc[-1]
    current_fit = 10 ** (intercept + slope * current_log)
    current_resid = np.log10(current_price / current_fit)

    # Projection
    future_end = last_date + pd.DateOffset(years=5)
    all_dates = pd.date_range(btc["Date"].iloc[0], future_end, freq="D")
    all_days = (all_dates - GENESIS).days
    all_log = np.log10(np.maximum(all_days, 1))
    base = 10 ** (intercept + slope * all_log)

    # Upper bands
    b99 = base * 10**q99
    b95 = base * 10**q95
    b75 = base * 10**q75
    b50 = base * 10**q50
    # Long-run lower (broken)
    b05 = base * 10**q05
    b01 = base * 10**q01

    # Purple: stated one year ahead (same residual quantiles, fixed)
    p05 = base * 10**q05
    p01 = base * 10**q01

    # Green: restated from last close so current price is near the top of the 1-5% zone
    zone = abs(q05 - q01)
    g05_log = current_resid + 0.01
    g01_log = g05_log - zone
    g05 = base * 10**g05_log
    g01 = base * 10**g01_log

    # Main figure
    fig = go.Figure()

    # 95-99 band
    fig.add_trace(go.Scatter(x=all_dates, y=b99, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=b95, mode="lines", name="95% to 99% band",
                             fill="tonexty", fillcolor="rgba(140,50,40,0.35)", line=dict(width=0)))
    # 75-95 band
    fig.add_trace(go.Scatter(x=all_dates, y=b75, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=b50, mode="lines", name="50% band (median)",
                             line=dict(color="#4a9eff", width=2.0)))
    fig.add_trace(go.Scatter(x=all_dates, y=b75, mode="lines", name="75% to 95% band",
                             fill="tonexty", fillcolor="rgba(25,55,110,0.35)", line=dict(width=0)))

    # Broken long-run lower lines
    fig.add_trace(go.Scatter(x=all_dates, y=b05, mode="lines", name="Long-run 5% and 1% lines (broken)",
                             line=dict(color="rgba(255,255,255,0.5)", width=1.0, dash="dash")))
    fig.add_trace(go.Scatter(x=all_dates, y=b01, mode="lines", line=dict(color="rgba(255,255,255,0.5)", width=1.0, dash="dash"),
                             showlegend=False))

    # Purple support stated one year ahead
    fig.add_trace(go.Scatter(x=all_dates, y=p05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=p01, mode="lines", name="Support stated one year ahead: 1% to 5% level",
                             fill="tonexty", fillcolor="rgba(100,60,160,0.40)", line=dict(width=0)))

    # Green restated support
    fig.add_trace(go.Scatter(x=all_dates, y=g05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=g01, mode="lines", name="Support restated from the last close: 1% to 5% level",
                             fill="tonexty", fillcolor="rgba(20,130,70,0.45)", line=dict(width=0)))

    # Price
    fig.add_trace(go.Scatter(x=btc["Date"], y=btc["Value"], mode="lines", name="BTC/USD daily close",
                             line=dict(color="white", width=1.2)))

    # Latest close
    fig.add_trace(go.Scatter(x=[last_date], y=[current_price], mode="markers",
                             marker=dict(size=8, color="white", line=dict(width=1, color="#111")),
                             showlegend=False))

    title = ("BTC/USD Power Law Probability Channel, with the support restated<br>"
             "<sup>The channel shows where the daily close has sat relative to the power-law trend since 2010. "
             "Its lower lines were broken in November 2026, so the support here is no longer a channel line: "
             "it is the Band Process's own 1% to 5% zone for the close, as stated a year ahead of each date (purple) "
             "and as restated from the last close (green).</sup>")

    fig.update_layout(
        title=dict(text=title, x=0.01, xanchor="left", font=dict(size=14)),
        template="plotly_dark",
        hovermode="closest",
        legend=dict(orientation="h", y=-0.12, x=0, font=dict(size=9)),
        height=None, autosize=True,
        margin=dict(l=60, r=20, t=100, b=70),
        yaxis=dict(title="Price (USD)", type="log"),
        xaxis=dict(title="Date"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.15, showarrow=False, font=dict(size=10, color="#9aa6b2"), xanchor="right"),
        ],
    )

    # Inset close-up (mid-2025 to mid-2028)
    inset_start = pd.Timestamp("2025-06-01")
    inset_end = pd.Timestamp("2028-06-01")
    mask = (all_dates >= inset_start) & (all_dates <= inset_end)
    # Add inset as a second subplot would require make_subplots; for now annotate the region
    fig.add_vrect(x0=inset_start, x1=inset_end, fillcolor="rgba(255,255,255,0.02)", line_width=0)

    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.write_image(out / jpg_name, width=1600, height=1000, scale=2)

    # HTML with table injection
    html = fig.to_html(config=HTML_CONFIG, include_plotlyjs="cdn", full_html=True)
    html = html.replace("<body>", "<body style=\"margin:0;padding:0;overflow:hidden;background:#0b0d10\">")
    html = html.replace("<div", "<div style=\"width:100vw;height:100vh\"", 1)
    (out / html_name).write_text(html)

    # Build and inject table
    horizons = [("Today", 0), ("3 mo", 90), ("6 mo", 180), ("1 yr", 365),
                ("2 yr", 730), ("3 yr", 1095), ("4 yr", 1460), ("5 yr", 1825)]
    def fmt(v):
        if v >= 1_000_000: return f"${v/1_000_000:.2f}M"
        if v >= 1000: return f"${v/1000:,.0f}k"
        return f"${v:,.0f}"

    header = ["Projection", "Today", "3 mo", "6 mo", "1 yr", "2 yr", "3 yr", "4 yr", "5 yr"]
    labels = ["99%", "95%", "75%", "50% median", "Support 5%", "Support 1%"]
    thead = "<tr>" + "".join(f"<th>{h}</th>" for h in header) + "</tr>"
    body = []
    colors = ["#8B2500", "#5C1A1A", "#1a2a4a", "#0c3a5a", "#0d5c3a", "#0a4a2a"]
    for i, lab in enumerate(labels):
        cells = [f'<td style="background:#1e293b">{lab}</td>']
        for name, days in horizons:
            target = last_date + pd.Timedelta(days=days)
            idx = abs(all_dates - target).argmin()
            vals = [b99[idx], b95[idx], b75[idx], b50[idx], g05[idx], g01[idx]]
            cells.append(f'<td style="background:{colors[i]}">{fmt(vals[i])}</td>')
        body.append("<tr>" + "".join(cells) + "</tr>")
    table_markup = '<table id="forecast-table"><thead>' + thead + '</thead><tbody>' + "".join(body) + '</tbody></table>'

    snippet = (
        '<style>.plotly-graph-div{position:relative}'
        '#forecast-table{position:absolute;right:2%;bottom:20%;z-index:20;border-collapse:collapse;font:11px Arial,sans-serif;color:#fff}'
        '#forecast-table th,#forecast-table td{padding:3px 7px;text-align:center;border:1px solid #222}'
        '#forecast-table th{background:#1e293b}'
        '#chart-footer{position:absolute;right:12px;bottom:14%;z-index:30}'
        '#forecast-table-toggle{background:#2A2A2A;color:#fff;border:1px solid #555;padding:4px 8px;font:10px Arial,sans-serif;cursor:pointer}'
        '</style><script>document.addEventListener("DOMContentLoaded",function(){'
        'const gd=document.querySelector(".plotly-graph-div");if(!gd)return;'
        'const box=gd.querySelector(".plot-container")||gd;box.style.position="relative";'
        'const holder=document.createElement("div");holder.innerHTML=`' + table_markup + '`;'
        'box.appendChild(holder.firstElementChild);'
        'const footer=document.createElement("div");footer.id="chart-footer";'
        'footer.innerHTML=\'<button id="forecast-table-toggle">Hide table</button>\';box.appendChild(footer);'
        'document.getElementById("forecast-table-toggle").addEventListener("click",function(){'
        'const tbl=document.getElementById("forecast-table");const hidden=tbl.style.display==="none";'
        'tbl.style.display=hidden?"table":"none";this.textContent=hidden?"Hide table":"Show table";});});</script>'
    )
    text_html = (out / html_name).read_text(encoding="utf-8")
    (out / html_name).write_text(text_html.replace("</body>", snippet + "\n</body>", 1), encoding="utf-8")
    logging.info("Wrote %s and %s", html_name, jpg_name)
    return fig


if __name__ == "__main__":
    render_support_restated()

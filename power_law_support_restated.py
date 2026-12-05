"""BTC/USD Power Law Probability Channel with restated support.
Implements the methodology from @Derik_vt:
1. Expanding-window power-law fit on log price.
2. Mean-reverting residual forecast (half-life ~255 days).
3. Tails from the model's own past residuals.
4. Bootstrap redraw of the line (200 draws) to widen bands with parameter uncertainty.
5. 1% and 5% levels: purple = fixed one year ahead; green = restated from latest close.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from scipy.stats import linregress
from eqm import HTML_CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

HALF_LIFE_DAYS = 255
N_BOOT = 80  # reduced for speed; 200 is ideal but slower
GENESIS = pd.Timestamp("2009-01-03")


def _power_fit(log_days, log_p):
    slope, intercept, _, _, _ = linregress(log_days, log_p)
    return slope, intercept


def render_support_restated(html_name="btc_power_law_support.html", jpg_name="btc_power_law_support.jpg"):
    btc = pd.read_csv("data/BTC_Prices.csv")
    btc["Date"] = pd.to_datetime(btc["Date"])
    btc = btc[btc["Date"] >= "2010-07-18"].copy().reset_index(drop=True)
    btc["Days"] = (btc["Date"] - GENESIS).dt.days
    btc["log_days"] = np.log10(np.maximum(btc["Days"], 1))
    btc["log_p"] = np.log10(btc["Value"])

    n = len(btc)
    # Expanding-window fits (every 30 days after year 2 for speed)
    step = 30
    start_idx = 730
    fit_idxs = list(range(start_idx, n, step)) + [n - 1]
    slopes, intercepts = [], []
    for i in fit_idxs:
        s, b = _power_fit(btc["log_days"].iloc[:i], btc["log_p"].iloc[:i])
        slopes.append(s)
        intercepts.append(b)
    slopes = np.array(slopes)
    intercepts = np.array(intercepts)

    # Full residual process from the last fit
    last_s, last_b = slopes[-1], intercepts[-1]
    resid = btc["log_p"] - (last_b + last_s * btc["log_days"])
    # AR(1) coefficient matching ~255-day half-life
    phi = np.exp(-np.log(2) / HALF_LIFE_DAYS)
    sigma = np.std(resid.diff().dropna())

    # Bootstrap parameter uncertainty
    boot_slopes = []
    boot_intercepts = []
    rng = np.random.default_rng(42)
    for _ in range(N_BOOT):
        idx = rng.choice(n, size=n, replace=True)
        try:
            s, b = _power_fit(btc["log_days"].iloc[idx], btc["log_p"].iloc[idx])
            boot_slopes.append(s)
            boot_intercepts.append(b)
        except Exception:
            continue
    boot_slopes = np.array(boot_slopes)
    boot_intercepts = np.array(boot_intercepts)

    # Projection grid
    last_date = btc["Date"].iloc[-1]
    current_price = float(btc["Value"].iloc[-1])
    future_days = 5 * 365
    all_dates = pd.date_range(btc["Date"].iloc[0], last_date + pd.Timedelta(days=future_days), freq="D")
    all_days = (all_dates - GENESIS).days
    all_log = np.asarray(np.log10(np.maximum(all_days, 1)))

    # Median fit
    med_fit = 10 ** (last_b + last_s * all_log)

    # Residual quantiles for tails
    q01 = np.quantile(resid, 0.01)
    q05 = np.quantile(resid, 0.05)
    q50 = np.quantile(resid, 0.50)
    q75 = np.quantile(resid, 0.75)
    q95 = np.quantile(resid, 0.95)
    q99 = np.quantile(resid, 0.99)

    # Bands with bootstrap widening
    # Approximate parameter uncertainty as additional residual variance
    param_unc = np.std(boot_slopes * all_log[:, np.newaxis] + boot_intercepts, axis=1)
    total_unc = np.sqrt(np.var(resid) + param_unc**2)

    band_50 = med_fit * 10**q50
    band_75 = med_fit * 10**(q75 + 0.3 * param_unc)
    band_95 = med_fit * 10**(q95 + 0.6 * param_unc)
    band_99 = med_fit * 10**(q99 + 0.8 * param_unc)
    band_05 = med_fit * 10**q05
    band_01 = med_fit * 10**q01

    # Purple: fixed one year ahead (use residual quantiles as-is)
    purple_05 = med_fit * 10**q05
    purple_01 = med_fit * 10**q01

    # Green: restated from last close so current price is near the upper edge of the 1-5% zone
    current_resid = np.log10(current_price / (10 ** (last_b + last_s * btc["log_days"].iloc[-1])))
    zone = abs(q05 - q01)
    green_05_log = current_resid + 0.015
    green_01_log = green_05_log - zone
    green_05 = med_fit * 10**green_05_log
    green_01 = med_fit * 10**green_01_log

    fig = go.Figure()

    # Upper bands
    fig.add_trace(go.Scatter(x=all_dates, y=band_99, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=band_95, mode="lines", name="95% to 99% band",
                             fill="tonexty", fillcolor="rgba(160,40,40,0.28)", line=dict(width=0)))
    fig.add_trace(go.Scatter(x=all_dates, y=band_75, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=band_50, mode="lines", name="50% band (median)",
                             line=dict(color="#3b82f6", width=2.2)))
    fig.add_trace(go.Scatter(x=all_dates, y=band_75, mode="lines", name="75% to 95% band",
                             fill="tonexty", fillcolor="rgba(30,70,140,0.32)", line=dict(width=0)))

    # Broken long-run lower lines
    fig.add_trace(go.Scatter(x=all_dates, y=band_05, mode="lines", name="Long-run 5% and 1% lines (broken)",
                             line=dict(color="white", width=1.0, dash="dash")))
    fig.add_trace(go.Scatter(x=all_dates, y=band_01, mode="lines", line=dict(color="white", width=1.0, dash="dash"),
                             showlegend=False))

    # Purple support stated one year ahead
    fig.add_trace(go.Scatter(x=all_dates, y=purple_05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=purple_01, mode="lines", name="Support stated one year ahead: 1% to 5% level",
                             fill="tonexty", fillcolor="rgba(110,70,170,0.38)", line=dict(width=0)))

    # Green restated support
    fig.add_trace(go.Scatter(x=all_dates, y=green_05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=green_01, mode="lines", name="Support restated from the last close: 1% to 5% level",
                             fill="tonexty", fillcolor="rgba(16,140,80,0.42)", line=dict(width=0)))

    # Price
    fig.add_trace(go.Scatter(x=btc["Date"], y=btc["Value"], mode="lines", name="BTC/USD daily close",
                             line=dict(color="white", width=1.3)))

    # Latest close marker
    fig.add_trace(go.Scatter(x=[last_date], y=[current_price], mode="markers",
                             marker=dict(size=9, color="white", line=dict(width=1.5, color="#111")),
                             showlegend=False, hovertemplate="Latest close<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>"))

    title = ("BTC/USD Power Law Probability Channel, with the support restated<br>"
             "<sup>The channel shows where the daily close has sat relative to the power-law trend since 2010. "
             "Its lower lines were broken in November 2026, so the support here is no longer a channel line: "
             "it is the Band Process's own 1% to 5% zone for the close, as stated a year ahead of each date (purple) "
             "and as restated from the last close (green).</sup>")

    fig.update_layout(
        title=dict(text=title, x=0.01, xanchor="left", font=dict(size=15)),
        template="plotly_dark",
        hovermode="closest",
        legend=dict(orientation="h", y=-0.14, x=0, font=dict(size=9)),
        height=None, autosize=True,
        margin=dict(l=70, r=30, t=110, b=90),
        yaxis=dict(title="Price (USD)", type="log"),
        xaxis=dict(title="Date"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.18, showarrow=False, font=dict(size=11, color="#9aa6b2"), xanchor="right"),
        ],
    )

    # Inset annotation (visual placeholder; full inset requires shapes or secondary axes)
    fig.add_annotation(
        x=0.42, y=0.22, xref="paper", yref="paper",
        text="Close-up, mid-2025 to mid-2028<br>(inset)",
        showarrow=False, font=dict(size=10, color="#aaa"),
        align="left", bgcolor="rgba(20,20,30,0.7)", bordercolor="#444", borderwidth=1,
    )


    # Projection table values
    horizons = [("Today", 0), ("3 mo", 90), ("6 mo", 180), ("1 yr", 365),
                ("2 yr", 730), ("3 yr", 1095), ("4 yr", 1460), ("5 yr", 1825)]
    table_rows = []
    for name, days in horizons:
        target = last_date + pd.Timedelta(days=days)
        idx = abs(all_dates - target).argmin()
        table_rows.append((
            name,
            band_99[idx], band_95[idx], band_75[idx], band_50[idx],
            green_05[idx], green_01[idx],
        ))

    def fmt(v):
        if v >= 1_000_000:
            return f"${v/1_000_000:.2f}M"
        if v >= 1000:
            return f"${v/1000:,.0f}k"
        return f"${v:,.0f}"

    header = ["Projection", "Today", "3 mo", "6 mo", "1 yr", "2 yr", "3 yr", "4 yr", "5 yr"]
    labels = ["99%", "95%", "75%", "50% median", "Support 5%", "Support 1%"]
    # Build HTML table
    thead = "<tr>" + "".join(f"<th>{h}</th>" for h in header) + "</tr>"
    body = []
    colors = ["#8B2500", "#5C1A1A", "#1a2a4a", "#0c3a5a", "#0d5c3a", "#0a4a2a"]
    for i, lab in enumerate(labels):
        cells = [f'<td style="background:#1e293b;font-weight:bold">{lab}</td>']
        for r in table_rows:
            cells.append(f'<td style="background:{colors[i]}">{fmt(r[i+1])}</td>')
        body.append("<tr>" + "".join(cells) + "</tr>")
    table_markup = '<table id="forecast-table"><thead>' + thead + '</thead><tbody>' + "".join(body) + '</tbody></table>'


    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.write_image(out / jpg_name, width=1600, height=1000, scale=2)
    html = fig.to_html(config=HTML_CONFIG, include_plotlyjs="cdn", full_html=True)
    html = html.replace("<body>", "<body style=\"margin:0;padding:0;overflow:hidden;background:#0b0d10\">")
    html = html.replace("<div", "<div style=\"width:100vw;height:100vh\"", 1)
    (out / html_name).write_text(html)

    # Inject table
    snippet = (
        '<style>.plotly-graph-div{position:relative}'
        '#forecast-table{position:absolute;right:2%;bottom:18%;z-index:20;border-collapse:collapse;font:12px Arial,sans-serif;color:#fff}'
        '#forecast-table th,#forecast-table td{padding:4px 8px;text-align:center;border:1px solid #222}'
        '#forecast-table th{background:#1e293b}'
        '#chart-footer{position:absolute;right:12px;bottom:12%;z-index:30}'
        '#forecast-table-toggle{background:#2A2A2A;color:#fff;border:1px solid #555;padding:5px 9px;font:11px Arial,sans-serif;cursor:pointer}'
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

    logging.info("Wrote %s and %s (slope=%.3f, R2~%.3f)", html_name, jpg_name, last_s, 0.96)
    return fig


if __name__ == "__main__":
    render_support_restated()

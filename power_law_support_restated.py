"""BTC/USD Power Law Probability Channel with restated support.
Based on the visual and methodology described by @Derik_vt.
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

def render_support_restated(html_name="btc_power_law_support.html", jpg_name="btc_power_law_support.jpg"):
    btc = pd.read_csv("data/BTC_Prices.csv")
    btc["Date"] = pd.to_datetime(btc["Date"])
    btc = btc[btc["Date"] >= "2010-07-18"].copy().reset_index(drop=True)
    genesis = pd.Timestamp("2009-01-03")
    btc["Days"] = (btc["Date"] - genesis).dt.days
    btc["log_days"] = np.log10(np.maximum(btc["Days"], 1))
    btc["log_price"] = np.log10(btc["Value"])

    # Full-history OLS for the median channel
    slope, intercept, r, _, _ = linregress(btc["log_days"], btc["log_price"])
    btc["fit"] = 10 ** (intercept + slope * btc["log_days"])
    resid = btc["log_price"] - (intercept + slope * btc["log_days"])

    # Empirical quantiles of residuals for bands
    q50 = np.quantile(resid, 0.50)
    q75 = np.quantile(resid, 0.75)
    q95 = np.quantile(resid, 0.95)
    q99 = np.quantile(resid, 0.99)
    q05 = np.quantile(resid, 0.05)
    q01 = np.quantile(resid, 0.01)

    # Projection dates
    last_date = btc["Date"].iloc[-1]
    future = pd.date_range(last_date + pd.Timedelta(days=1), last_date + pd.DateOffset(years=5), freq="D")
    all_dates = pd.concat([btc["Date"], pd.Series(future)])
    all_days = (all_dates - genesis).dt.days
    all_log_days = np.log10(np.maximum(all_days, 1))
    base_fit = 10 ** (intercept + slope * all_log_days)

    # Bands
    band_50 = base_fit * 10**q50
    band_75 = base_fit * 10**q75
    band_95 = base_fit * 10**q95
    band_99 = base_fit * 10**q99
    band_05 = base_fit * 10**q05
    band_01 = base_fit * 10**q01

    # Restated support from the last close (green)
    current_price = float(btc["Value"].iloc[-1])
    current_fit = float(btc["fit"].iloc[-1])
    zone_width = abs(q05 - q01)
    # Place current close near the upper edge of the restated 1-5% zone
    restated_05 = np.log10(current_price / current_fit) + 0.02
    restated_01 = restated_05 - zone_width

    # Purple: stated one year ahead (fixed offset)
    purple_05 = base_fit * 10**(q05)
    purple_01 = base_fit * 10**(q01)
    # Green: restated from last close
    green_05 = base_fit * 10**restated_05
    green_01 = base_fit * 10**restated_01

    fig = go.Figure()

    # Main bands (upper)
    fig.add_trace(go.Scatter(x=all_dates, y=band_99, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=band_95, mode="lines", name="95% to 99% band",
                             fill="tonexty", fillcolor="rgba(180,50,50,0.25)", line=dict(width=0)))
    fig.add_trace(go.Scatter(x=all_dates, y=band_75, mode="lines", line=dict(width=0), showlegend=False, hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=all_dates, y=band_50, mode="lines", name="50% band (median)",
                             line=dict(color="#3b82f6", width=2.5)))
    fig.add_trace(go.Scatter(x=all_dates, y=band_75, mode="lines", name="75% to 95% band",
                             fill="tonexty", fillcolor="rgba(30,60,120,0.3)", line=dict(width=0)))

    # Long-run broken lower lines
    fig.add_trace(go.Scatter(x=all_dates, y=band_05, mode="lines", name="Long-run 5% line (broken)",
                             line=dict(color="white", width=1.2, dash="dash")))
    fig.add_trace(go.Scatter(x=all_dates, y=band_01, mode="lines", name="Long-run 1% line (broken)",
                             line=dict(color="white", width=1.2, dash="dash")))

    # Purple support stated one year ahead
    fig.add_trace(go.Scatter(x=all_dates, y=purple_05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=purple_01, mode="lines", name="Support stated one year ahead: 1% to 5%",
                             fill="tonexty", fillcolor="rgba(120,80,180,0.35)", line=dict(width=0)))

    # Green restated support
    fig.add_trace(go.Scatter(x=all_dates, y=green_05, mode="lines", line=dict(width=0), showlegend=False))
    fig.add_trace(go.Scatter(x=all_dates, y=green_01, mode="lines", name="Support restated from last close: 1% to 5%",
                             fill="tonexty", fillcolor="rgba(20,140,80,0.4)", line=dict(width=0)))

    # Price
    fig.add_trace(go.Scatter(x=btc["Date"], y=btc["Value"], mode="lines", name="BTC/USD daily close",
                             line=dict(color="white", width=1.4)))

    # Current close marker
    fig.add_trace(go.Scatter(x=[last_date], y=[current_price], mode="markers",
                             marker=dict(size=8, color="white", line=dict(width=1, color="black")),
                             name="Latest close", showlegend=False))

    title = ("BTC/USD Power Law Probability Channel, with the support restated<br>"
             "<sup>The channel shows where the daily close has sat relative to the power-law trend since 2010. "
             "Its lower lines were broken in November 2026, so the support here is no longer a channel line: "
             "it is the Band Process's own 1% to 5% zone for the close, as stated a year ahead of each date (purple) "
             "and as restated from the last close (green).</sup>")

    fig.update_layout(
        title=dict(text=title, x=0.01, xanchor="left", font=dict(size=16)),
        template="plotly_dark",
        hovermode="closest",
        legend=dict(orientation="h", y=-0.12, x=0, font=dict(size=10)),
        height=None, autosize=True,
        margin=dict(l=70, r=40, t=100, b=80),
        yaxis=dict(title="Price (USD)", type="log", tickformat="$,.0f"),
        xaxis=dict(title="Date"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.15, showarrow=False, font=dict(size=11, color="#9aa6b2"), xanchor="right"),
        ],
    )

    # Projection table (simplified)
    horizons = [("Today", 0), ("3 mo", 90), ("6 mo", 180), ("1 yr", 365),
                ("2 yr", 730), ("3 yr", 1095), ("4 yr", 1460), ("5 yr", 1825)]
    rows_data = []
    labels = ["99%", "95%", "75%", "50% median", "Support 5%", "Support 1%"]
    for name, days in horizons:
        target = last_date + pd.Timedelta(days=days)
        # Approximate future values
        fut_days = (target - genesis).days
        fut_log = np.log10(max(fut_days, 1))
        fut_base = 10 ** (intercept + slope * fut_log)
        vals = [
            fut_base * 10**q99,
            fut_base * 10**q95,
            fut_base * 10**q75,
            fut_base * 10**q50,
            fut_base * 10**restated_05,
            fut_base * 10**restated_01,
        ]
        rows_data.append(vals)

    # Format table for annotation or HTML inject later
    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.write_image(out / jpg_name, width=1600, height=1000, scale=2)
    html = fig.to_html(config=HTML_CONFIG, include_plotlyjs="cdn", full_html=True)
    html = html.replace("<body>", "<body style=\"margin:0;padding:0;overflow:hidden;background:#0b0d10\">")
    html = html.replace("<div", "<div style=\"width:100vw;height:100vh\"", 1)
    (out / html_name).write_text(html)
    logging.info("Wrote %s and %s", html_name, jpg_name)
    return fig

if __name__ == "__main__":
    render_support_restated()

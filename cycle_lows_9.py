"""Fred Krueger-style 9-point Power Law of Lows — lowest close in each half epoch."""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from eqm import HTML_CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def render_cycle_lows_9(html_name="btc_cycle_lows_9.html", jpg_name="btc_cycle_lows_9.jpg"):
    # Nine half-epoch lows (approximate prices)
    lows = [
        ("Jan 2011", "2011-01-15", 0.5),
        ("Nov 2012", "2012-11-15", 12.0),
        ("Jan 2015", "2015-01-14", 175.0),
        ("Aug 2016", "2016-08-15", 570.0),
        ("Dec 2018", "2018-12-15", 3150.0),
        ("May 2020", "2020-05-15", 8800.0),
        ("Nov 2022", "2022-11-21", 15700.0),
        ("Sep 2024", "2024-09-15", 54000.0),
        ("Jun 2026", "2026-06-15", 58000.0),
    ]
    df = pd.DataFrame(lows, columns=["Label", "Date", "Price"])
    df["Date"] = pd.to_datetime(df["Date"])
    genesis = pd.Timestamp("2009-01-03")
    bpd = 977635 / (pd.Timestamp("2026-11-26") - genesis).days
    df["Height"] = ((df["Date"] - genesis).dt.days * bpd).astype(int)

    log_h = np.log10(df["Height"])
    log_p = np.log10(df["Price"])
    from scipy.stats import linregress
    slope, intercept, r, pval, se = linregress(log_h, log_p)
    r2 = r ** 2
    h_fit = np.linspace(df["Height"].min() * 0.8, df["Height"].max() * 1.1, 100)
    p_fit = 10 ** (intercept + slope * np.log10(h_fit))

    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=h_fit, y=p_fit, mode="lines", name="OLS fit",
        line=dict(color="#3b82f6", width=2.0),
        hovertemplate="Fit<br>Height %{x:,.0f}<br>$%{y:,.0f}<extra></extra>",
    ))
    fig.add_trace(go.Scatter(
        x=df["Height"], y=df["Price"], mode="markers+text", name="Half-epoch low",
        marker=dict(size=9, color="#ef4444", line=dict(width=1, color="#7f1d1d")),
        text=df["Label"], textposition="bottom right",
        hovertemplate="%{text}<br>Height %{x:,.0f}<br>$%{y:,.0f}<extra></extra>",
    ))
    # Actual BTC price
    px = pd.read_csv("data/BTC_Prices.csv")
    px["Date"] = pd.to_datetime(px["Date"])
    genesis = pd.Timestamp("2009-01-03")
    bpd = 977635 / (pd.Timestamp("2026-11-26") - genesis).days
    px["Height"] = ((px["Date"] - genesis).dt.days * bpd).astype(int)
    fig.add_trace(go.Scatter(
        x=px["Height"], y=px["Value"], mode="lines", name="BTC price",
        line=dict(color="#f5a24a", width=1.2), opacity=0.85,
        hovertemplate="BTC<br>Height %{x:,.0f}<br>$%{y:,.0f}<extra></extra>",
    ))
    title = (
        f"Bitcoin Power Law of Lows (9 Half-Epochs)<br>"
        f"<sup>Lowest daily close in each 105,000-block window · Slope {slope:.3f} · R² {r2:.4%}</sup>"
    )
    fig.update_layout(
        title=dict(text=title, x=0.5, xanchor="center"),
        template="plotly_dark", hovermode="closest",
        legend=dict(orientation="h", y=-0.12, x=0),
        height=None, autosize=True, margin=dict(l=60, r=40, t=80, b=60),
        xaxis=dict(title="Block height (log scale)", type="log"),
        yaxis=dict(title="Price, USD (log scale)", type="log"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.08, showarrow=False, font=dict(size=11, color="#9aa6b2"),
                 xanchor="right"),
            dict(text="OLS on log-price vs log-block-height of nine half-epoch lows.",
                 xref="paper", yref="paper", x=0, y=-0.08, showarrow=False,
                 font=dict(size=10, color="#64748b"), xanchor="left"),
        ],
    )
    out = Path("charts")
    out.mkdir(exist_ok=True)
    html = fig.to_html(config=HTML_CONFIG, include_plotlyjs="cdn", full_html=True)
    html = html.replace("<body>", "<body style=\"margin:0;padding:0;overflow:hidden;background:#0b0d10\">")
    html = html.replace("<div", "<div style=\"width:100vw;height:100vh\"", 1)
    (out / html_name).write_text(html)
    fig.write_image(out / jpg_name, width=1200, height=800, scale=2)
    logging.info("Wrote %s  slope=%.3f R2=%.5f", html_name, slope, r2)
    return fig


if __name__ == "__main__":
    render_cycle_lows_9()

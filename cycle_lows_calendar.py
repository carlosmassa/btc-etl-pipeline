"""Bitcoin Power Law of Cycle Lows — calendar time version with 10-year projection."""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from eqm import HTML_CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def render_cycle_lows_calendar(html_name="btc_cycle_lows_calendar.html", jpg_name="btc_cycle_lows_calendar.jpg"):
    # Five bear market lows
    lows = [
        ("Nov 2011", "2011-11-18", 2.1),
        ("Jan 2015", "2015-01-14", 175.0),
        ("Dec 2018", "2018-12-15", 3150.0),
        ("Nov 2022", "2022-11-21", 15700.0),
        ("Jun 2026", "2026-06-15", 58000.0),
    ]
    df = pd.DataFrame(lows, columns=["Label", "Date", "Price"])
    df["Date"] = pd.to_datetime(df["Date"])
    # Days since genesis
    genesis = pd.Timestamp("2009-01-03")
    df["Days"] = (df["Date"] - genesis).dt.days
    log_d = np.log10(df["Days"])
    log_p = np.log10(df["Price"])
    from scipy.stats import linregress
    slope, intercept, r, pval, se = linregress(log_d, log_p)
    r2 = r ** 2
    # Fit line + 10-year projection
    last_date = pd.Timestamp("2026-12-01")
    proj_end = last_date + pd.DateOffset(years=10)
    dates_fit = pd.date_range(df["Date"].min() - pd.DateOffset(months=6), proj_end, freq="D")
    days_fit = (dates_fit - genesis).days
    p_fit = 10 ** (intercept + slope * np.log10(np.maximum(days_fit, 1)))

    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=dates_fit, y=p_fit, mode="lines", name="OLS fit + 10y projection",
        line=dict(color="#3b82f6", width=2.0),
        hovertemplate="Fit<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    fig.add_trace(go.Scatter(
        x=df["Date"], y=df["Price"], mode="markers+text", name="Bear market low",
        marker=dict(size=10, color="#ef4444", line=dict(width=1, color="#7f1d1d")),
        text=df["Label"], textposition="top center",
        hovertemplate="%{text}<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    # Vertical line at today
    fig.add_vline(x=last_date, line_dash="dot", line_color="#64748b", opacity=0.5)
    title = (
        f"Bitcoin Power Law of Cycle Lows (Calendar Time)<br>"
        f"<sup>OLS slope {slope:.3f} · R² {r2:.4%} · 10-year projection</sup>"
    )
    fig.update_layout(
        title=dict(text=title, x=0.5, xanchor="center"),
        template="plotly_dark", hovermode="closest",
        legend=dict(orientation="h", y=-0.12, x=0),
        height=640, margin=dict(l=60, r=40, t=80, b=60),
        xaxis=dict(title="Date"),
        yaxis=dict(title="Price, USD (log scale)", type="log"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.08, showarrow=False, font=dict(size=11, color="#9aa6b2"),
                 xanchor="right"),
            dict(text="OLS regression on log-price vs log-days-since-genesis of five cycle lows, projected 10 years.",
                 xref="paper", yref="paper", x=0, y=-0.08, showarrow=False,
                 font=dict(size=10, color="#64748b"), xanchor="left"),
        ],
    )
    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.write_html(out / html_name, config=HTML_CONFIG)
    fig.write_image(out / jpg_name, width=1200, height=800, scale=2)
    logging.info("Wrote %s and %s  slope=%.3f R2=%.5f", html_name, jpg_name, slope, r2)
    return fig


if __name__ == "__main__":
    render_cycle_lows_calendar()

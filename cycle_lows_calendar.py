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

    # Confidence and prediction intervals (95%)
    from scipy.stats import t
    x = np.log10(df["Days"].to_numpy())
    y = np.log10(df["Price"].to_numpy())
    n = len(x)
    yhat = intercept + slope * x
    s = np.sqrt(np.sum((y - yhat)**2) / (n - 2))
    xbar = x.mean()
    sxx = np.sum((x - xbar)**2)
    t_crit = t.ppf(0.975, n - 2)
    x0 = np.log10(np.maximum(days_fit, 1))
    se_mean = s * np.sqrt(1/n + (x0 - xbar)**2 / sxx)
    se_pred = s * np.sqrt(1 + 1/n + (x0 - xbar)**2 / sxx)
    y0 = intercept + slope * x0
    ci_lo = 10 ** (y0 - t_crit * se_mean)
    ci_hi = 10 ** (y0 + t_crit * se_mean)
    pi_lo = 10 ** (y0 - t_crit * se_pred)
    pi_hi = 10 ** (y0 + t_crit * se_pred)

    fig = go.Figure()
    # PI band as closed polygon (off by default)
    pi_x = list(dates_fit) + list(dates_fit[::-1])
    pi_y = list(pi_hi) + list(pi_lo[::-1])
    fig.add_trace(go.Scatter(
        x=pi_x, y=pi_y, mode="lines", name="95% Prediction Interval",
        fill="toself", fillcolor="rgba(59,130,246,0.08)",
        line=dict(width=0), visible="legendonly",
        hovertemplate="PI<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    # CI band as closed polygon (off by default)
    ci_x = list(dates_fit) + list(dates_fit[::-1])
    ci_y = list(ci_hi) + list(ci_lo[::-1])
    fig.add_trace(go.Scatter(
        x=ci_x, y=ci_y, mode="lines", name="95% Confidence Interval",
        fill="toself", fillcolor="rgba(34,197,94,0.12)",
        line=dict(width=0), visible="legendonly",
        hovertemplate="CI<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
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
    # Actual BTC price
    px = pd.read_csv("data/BTC_Prices.csv")
    px["Date"] = pd.to_datetime(px["Date"])
    fig.add_trace(go.Scatter(
        x=px["Date"], y=px["Value"], mode="lines", name="BTC price",
        line=dict(color="#f5a24a", width=1.2), opacity=0.85,
        hovertemplate="BTC<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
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
        height=None, autosize=True, margin=dict(l=60, r=40, t=80, b=60),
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
    html = fig.to_html(config=HTML_CONFIG, include_plotlyjs="cdn", full_html=True)
    html = html.replace("<body>", "<body style=\"margin:0;padding:0;overflow:hidden;background:#0b0d10\">")
    html = html.replace("<div", "<div style=\"width:100vw;height:100vh\"", 1)
    (out / html_name).write_text(html)
    fig.write_image(out / jpg_name, width=1200, height=800, scale=2)
    logging.info("Wrote %s and %s  slope=%.3f R2=%.5f", html_name, jpg_name, slope, r2)
    return fig


if __name__ == "__main__":
    render_cycle_lows_calendar()

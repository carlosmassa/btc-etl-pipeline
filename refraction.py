"""Bitcoin Refraction Model — power-law floor + logistic decay on higher quantiles.
Approximates Plan C's Refraction Model using quantile regression on log-price vs log-block-height.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from eqm import HTML_CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

ALPHA = 1.25
C_DECAY = 0.01968


def estimate_heights(dates):
    """Approximate block height from calendar date (genesis 2009-01-03 = 0)."""
    genesis = pd.Timestamp("2009-01-03")
    days_to_ref = (pd.Timestamp("2026-11-26") - genesis).days
    bpd = 977635 / days_to_ref
    return ((dates - genesis).days * bpd).astype(int)


def decay_s(h):
    """S(h) = 1 - tanh(c * u / 2)^alpha , u = h / 100_000"""
    u = h / 100_000.0
    return 1.0 - np.tanh(C_DECAY * u / 2.0) ** ALPHA


def render_refraction(html_name="btc_refraction.html", jpg_name="btc_refraction.jpg"):
    import statsmodels.api as sm
    price = pd.read_csv("data/BTC_Prices.csv", parse_dates=["Date"]).set_index("Date")["Value"]
    price = price[price.index >= "2011-01-01"].dropna()
    heights = estimate_heights(price.index)
    log_h = np.log10(heights)
    log_p = np.log10(price.to_numpy())
    X = sm.add_constant(log_h)
    # 5% quantile regression = power-law anchor
    res = sm.QuantReg(log_p, X).fit(q=0.05)
    beta0, beta1 = res.params
    a = 10 ** (beta0 + beta1 * log_h)
    s = decay_s(heights)
    logging.info("Fitted beta0=%.3f beta1=%.3f  anchor_now=%.0f", beta0, beta1, a[-1])

    # Calibrate z_q for higher quantiles
    def calibrate_z(target_q):
        log_ratio = np.log10(np.maximum(price.to_numpy() / a, 1e-6))
        above = price.to_numpy() > a
        if above.sum() < 50:
            return 0.2
        required = log_ratio[above] / np.maximum(s[above], 0.01)
        return float(np.quantile(required, min(target_q * 0.55, 0.85)))

    z_map = {q: calibrate_z(q) for q in [0.25, 0.50, 0.75, 0.95, 0.999]}
    # Lower parallel band (0.1% style) — shift intercept
    delta_low = -0.12
    floor_low = 10 ** ((beta0 + delta_low) + beta1 * log_h)

    fig = go.Figure()
    # Price
    fig.add_trace(go.Scatter(
        x=price.index, y=price, mode="lines", name="BTC Price",
        line=dict(color="#f8fafc", width=1.8),
        hovertemplate="Price<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    # Deep floor (parallel)
    fig.add_trace(go.Scatter(
        x=price.index, y=floor_low, mode="lines", name="0.1% floor",
        line=dict(color="#1e40af", width=1.4),
        hovertemplate="0.1%<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    # Anchor
    fig.add_trace(go.Scatter(
        x=price.index, y=a, mode="lines", name="Anchor (5%)",
        line=dict(color="#3b82f6", width=1.6),
        hovertemplate="Anchor<br>%{x|%d %b %Y}<br>$%{y:,.0f}<extra></extra>",
    ))
    # Higher quantiles
    colors = {0.25: "#22c55e", 0.50: "#eab308", 0.75: "#f97316", 0.95: "#ef4444", 0.999: "#a855f7"}
    bands = {}
    for q in [0.25, 0.50, 0.75, 0.95, 0.999]:
        z = z_map[q]
        band = a * (10 ** (z * s))
        bands[q] = band
        fig.add_trace(go.Scatter(
            x=price.index, y=band, mode="lines", name=f"{q:.0%} quantile",
            line=dict(color=colors.get(q, "#94a3b8"), width=1.1, dash="dot"),
            hovertemplate=f"{q:.0%}<br>%{{x|%d %b %Y}}<br>$%{{y:,.0f}}<extra></extra>",
        ))

    latest = price.iloc[-1]
    fair = bands[0.50][-1]
    floor01 = floor_low[-1]
    anchor_now = a[-1]
    # Simple percentile label
    if latest < floor01:
        pct_label = "below 0.1%"
    elif latest < anchor_now:
        pct_label = "~1st–5th"
    else:
        pct_label = "above 5%"
    title = (
        f"Bitcoin Refraction Model<br>"
        f"<sup>Trend-Based Fair Value ${fair:,.0f} · "
        f"Last close ${latest:,.0f} · {pct_label} · "
        f"0.1% floor ${floor01:,.0f}</sup>"
    )
    fig.update_layout(
        title=dict(text=title, x=0.5, xanchor="center"),
        template="plotly_dark", hovermode="closest",
        legend=dict(orientation="h", y=-0.14, x=0),
        height=760, margin=dict(l=60, r=40, t=90, b=70),
        yaxis=dict(title="BTC Price (USD)", type="log"),
        annotations=[
            dict(text="Chart by: @CarlesMassa", xref="paper", yref="paper",
                 x=1, y=-0.10, showarrow=False, font=dict(size=11, color="#9aa6b2"),
                 xanchor="right"),
            dict(text="Anchor: 5% quantile regression. Higher bands decay toward the floor. Lower band is a parallel power-law shift.",
                 xref="paper", yref="paper", x=0, y=-0.10, showarrow=False,
                 font=dict(size=10, color="#64748b"), xanchor="left"),
        ],
    )
    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.write_html(out / html_name, config=HTML_CONFIG)
    fig.write_image(out / jpg_name, width=1400, height=900, scale=2)
    logging.info("Wrote %s and %s", html_name, jpg_name)
    logging.info("Latest: price=%.0f fair=%.0f anchor=%.0f floor01=%.0f", latest, fair, anchor_now, floor01)
    return fig


if __name__ == "__main__":
    render_refraction()

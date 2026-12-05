import logging
from pathlib import Path

import pandas as pd

import transform as t
from eqm import (
    compute_mayer, compute_rainbow, compute_asymmetric_risk,
    render_ribbon, render_ribbon_price, render_ribbon_report,
    render_trades, render_backtest, render_rainbow, render_rainbow_zoom,
    render_rainbow_risk, render_envelope, render_eqm_fits, render_asymmetric,
)
from mvrv import compute_bands, render as render_mvrv, render_sma_charts, render_sth_chart, render_sth_inflections, render_momentum_chart, render_mvrv_envelope, render_lth_chart, render_sth_lth_chart
from model_health import compute_model_health, render_health_chart
from nlb import compute_nlb, render_nlb_basic, render_nlb_regression
from neutral import compute_neutral, render_neutral
from etf_flows import render_etf_flows
from hash_ribbons import render_hash_ribbons
from rsi import render_rsi
from compass import render_compass
from refraction import render_refraction
from cycle_lows import render_cycle_lows
from cycle_lows_calendar import render_cycle_lows_calendar
from cycle_lows_9 import render_cycle_lows_9
from cycle_lows_9_calendar import render_cycle_lows_9_calendar
from cycle_lows_9_deviation import render_cycle_lows_9_deviation
from cycle_lows_9_gold import render_cycle_lows_9_gold
from power_law_support_restated import render_support_restated
from stability import compute_power_law_stability, render_stability_chart

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def write_full_index() -> None:
    t.CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    html = Path("index_template.html").read_text(encoding="utf-8")
    index_path = t.CHARTS_DIR / "index.html"
    index_path.write_text(html, encoding="utf-8")
    logging.info("Wrote %s", index_path)


def main() -> None:
    btc = t.clean_btc()
    t.render_chart(
        t.fit_power_law(btc, series_label="BTC/USD"),
        title="BTCUSD Power Law Probability Channel",
        yaxis_title="Price (USD)",
        series_name="Price",
        html_name="btc_usd_chart.html",
        jpg_name="btc_usd_chart.jpg",
        value_style="usd",
        fair_value_prefix="$",
        line_color="orange",
        show_forecast_table=True,
    )
    render_stability_chart(
        compute_power_law_stability(btc),
        title="BTCUSD Power Law Stabilization",
        html_name="btc_usd_stability.html",
        jpg_name="btc_usd_stability.jpg",
        series_label="BTCUSD price",
        show_extrema_table=True,
    )

    render_health_chart(
        compute_model_health(btc),
        title="BTCUSD Power Law Health",
        html_name="btc_usd_health.html",
        jpg_name="btc_usd_health.jpg",
        series_label="BTCUSD",
    )

    render_health_chart(
        compute_model_health(btc, floor_q=0.001),
        title="BTCUSD Power Law Health — 0.1% floor",
        html_name="btc_usd_health_q001.html",
        jpg_name="btc_usd_health_q001.jpg",
        series_label="BTCUSD",
    )

    ratio = t.clean_btc_gold_ratio()
    t.render_chart(
        t.fit_power_law(ratio, series_label="BTC/Gold"),
        title="BTC/GOLD Power Law Probability Channel",
        yaxis_title="Ounces of gold per BTC",
        series_name="BTC/Gold",
        html_name="btc_gold_ratio_chart.html",
        jpg_name="btc_gold_ratio_chart.jpg",
        value_style="ratio",
        fair_value_prefix="",
        line_color="#FFD700",
        show_forecast_table=True,
    )
    render_stability_chart(
        compute_power_law_stability(ratio),
        title="BTC/GOLD Power Law Stabilization",
        html_name="btc_gold_ratio_stability.html",
        jpg_name="btc_gold_ratio_stability.jpg",
        series_label="BTC/GOLD ratio",
        show_extrema_table=True,
    )

    render_health_chart(
        compute_model_health(ratio),
        title="BTC/GOLD Power Law Health",
        html_name="btc_gold_ratio_health.html",
        jpg_name="btc_gold_ratio_health.jpg",
        series_label="BTC/GOLD",
    )

    render_health_chart(
        compute_model_health(ratio, floor_q=0.001),
        title="BTC/GOLD Power Law Health — 0.1% floor",
        html_name="btc_gold_ratio_health_q001.html",
        jpg_name="btc_gold_ratio_health_q001.jpg",
        series_label="BTC/GOLD",
    )
    eqm = compute_mayer(btc)
    rainbow = compute_rainbow(btc)
    render_ribbon(eqm, html_name="btc_eqm_ribbon.html", jpg_name="btc_eqm_ribbon.jpg")
    render_ribbon_price(
        eqm, html_name="btc_eqm_ribbon_price.html", jpg_name="btc_eqm_ribbon_price.jpg",
        risk_series=rainbow["risk"],
    )
    render_ribbon_report(eqm, html_name="btc_eqm_report.html", jpg_name="btc_eqm_report.jpg")
    render_trades(eqm, html_name="btc_eqm_trades.html", jpg_name="btc_eqm_trades.jpg")
    render_backtest(eqm, html_name="btc_eqm_backtest.html", jpg_name="btc_eqm_backtest.jpg")
    render_rainbow(rainbow, html_name="btc_eqm_rainbow.html", jpg_name="btc_eqm_rainbow.jpg")
    render_rainbow_zoom(rainbow, html_name="btc_eqm_rainbow_zoom.html", jpg_name="btc_eqm_rainbow_zoom.jpg")
    render_rainbow_risk(rainbow, html_name="btc_eqm_risk.html", jpg_name="btc_eqm_risk.jpg")
    render_envelope(rainbow, btc, html_name="btc_eqm_envelope.html", jpg_name="btc_eqm_envelope.jpg")
    render_eqm_fits(rainbow, btc, html_name="btc_eqm_fits.html", jpg_name="btc_eqm_fits.jpg")
    ohlc_path = Path("data/BTC_OHLC.csv")
    if ohlc_path.exists():
        ohlc = pd.read_csv(ohlc_path)
        asym = compute_asymmetric_risk(ohlc)
        render_asymmetric(asym, rainbow, html_name="btc_eqm_asymmetric.html", jpg_name="btc_eqm_asymmetric.jpg")
        mvrv = pd.read_csv("data/BTC_MVRV.csv", parse_dates=["Date"]).set_index("Date")
        render_mvrv(compute_bands(mvrv), html_name="btc_mvrv_bands.html", jpg_name="btc_mvrv_bands.jpg")
        render_mvrv_envelope()
        render_sma_charts(mvrv)
        render_sth_chart()
        render_sth_inflections()
        render_lth_chart()
        render_sth_lth_chart()
        render_momentum_chart(mvrv)
    nlb = compute_nlb(btc)
    render_nlb_basic(nlb)
    render_nlb_regression(nlb)
    neutral = compute_neutral(btc)
    render_neutral(neutral)
    render_etf_flows()
    render_hash_ribbons()
    render_rsi()
    render_compass()
    render_refraction()
    render_cycle_lows()
    render_cycle_lows_calendar()
    render_cycle_lows_9()
    render_cycle_lows_9_calendar()
    render_cycle_lows_9_deviation()
    render_cycle_lows_9_gold()
    render_support_restated()
    write_full_index()


if __name__ == "__main__":
    main()

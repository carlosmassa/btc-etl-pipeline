import logging
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

CHARTS_DIR = Path("charts")
REQUIRED = [
    "btc_usd_chart.html",
    "btc_usd_chart.jpg",
    "btc_gold_ratio_chart.html",
    "btc_gold_ratio_chart.jpg",
    "btc_usd_stability.html",
    "btc_usd_stability.jpg",
    "btc_gold_ratio_stability.html",
    "btc_gold_ratio_stability.jpg",
    "btc_usd_health.html",
    "btc_usd_health.jpg",
    "btc_gold_ratio_health.html",
    "btc_gold_ratio_health.jpg",
    "btc_usd_health_q001.html",
    "btc_usd_health_q001.jpg",
    "btc_gold_ratio_health_q001.html",
    "btc_gold_ratio_health_q001.jpg",
    "btc_eqm_ribbon.html",
    "btc_eqm_ribbon.jpg",
    "btc_eqm_ribbon_price.html",
    "btc_eqm_ribbon_price.jpg",
    "btc_eqm_report.html",
    "btc_eqm_report.jpg",
    "btc_eqm_trades.html",
    "btc_eqm_trades.jpg",
    "btc_eqm_backtest.html",
    "btc_eqm_backtest.jpg",
    "btc_eqm_rainbow.html",
    "btc_eqm_rainbow.jpg",
    "btc_eqm_rainbow_zoom.html",
    "btc_eqm_rainbow_zoom.jpg",
    "btc_eqm_risk.html",
    "btc_eqm_risk.jpg",
    "btc_usd_nlb.html",
    "btc_usd_nlb.jpg",
    "btc_usd_nlb_regression.html",
    "btc_usd_nlb_regression.jpg",
    "btc_neutral_price.html",
    "btc_neutral_price.jpg",
    "btc_etf_flows.html",
    "btc_etf_flows.jpg",
    "btc_hash_ribbons.html",
    "btc_hash_ribbons.jpg",
    "btc_rsi.html",
    "btc_rsi.jpg",
    "btc_compass.html",
    "btc_compass.jpg",
    "btc_refraction.html",
    "btc_refraction.jpg",
    "btc_cycle_lows.html",
    "btc_cycle_lows.jpg",
    "btc_cycle_lows_calendar.html",
    "btc_cycle_lows_calendar.jpg",
    "btc_cycle_lows_9.html",
    "btc_cycle_lows_9.jpg",
    "btc_cycle_lows_9_calendar.html",
    "btc_cycle_lows_9_calendar.jpg",
    "btc_cycle_lows_9_deviation.html",
    "btc_cycle_lows_9_deviation.jpg",
    "btc_cycle_lows_9_gold.html",
    "btc_cycle_lows_9_gold.jpg",
    "btc_power_law_support.html",
    "btc_power_law_support.jpg",
    "btc_power_law_support_exact.html",
    "btc_power_law_support_exact.png",
    "btc_trend_slopes.html",
    "btc_trend_slopes.jpg",
    "index.html",
]


def load_data() -> None:
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    missing = [str(CHARTS_DIR / name) for name in REQUIRED if not (CHARTS_DIR / name).exists()]
    if missing:
        raise FileNotFoundError(f"Expected chart files missing: {', '.join(missing)}")
    logging.info("Chart artifacts ready in %s: %s", CHARTS_DIR, ", ".join(REQUIRED))


if __name__ == "__main__":
    try:
        load_data()
    except Exception as exc:
        logging.error("Load failed: %s", exc)
        raise

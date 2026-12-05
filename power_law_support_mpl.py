"""BTC/USD Power Law with restated support — matplotlib version for closer visual match."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import numpy as np
import pandas as pd
from scipy.stats import linregress
from pathlib import Path

GENESIS = pd.Timestamp("2009-01-03")

def render_support_mpl(jpg_name="btc_power_law_support.jpg"):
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
    current_fit = 10 ** (intercept + slope * btc["log_days"].iloc[-1])
    current_resid = np.log10(current_price / current_fit)

    future_end = last_date + pd.DateOffset(years=5)
    all_dates = pd.date_range(btc["Date"].iloc[0], future_end, freq="D")
    all_log = np.log10(np.maximum((all_dates - GENESIS).days, 1))
    base = 10 ** (intercept + slope * all_log)

    b99 = base * 10**q99
    b95 = base * 10**q95
    b75 = base * 10**q75
    b50 = base * 10**q50
    b05 = base * 10**q05
    b01 = base * 10**q01

    zone = abs(q05 - q01)
    g05_log = current_resid + 0.008
    g01_log = g05_log - zone
    g05 = base * 10**g05_log
    g01 = base * 10**g01_log

    fig, ax = plt.subplots(figsize=(16, 9), facecolor="#0b0d10")
    ax.set_facecolor("#0b0d10")

    ax.fill_between(all_dates, b95, b99, color="#8B3A3A", alpha=0.35, label="95% to 99% band")
    ax.fill_between(all_dates, b50, b75, color="#1a3a6a", alpha=0.35, label="75% to 95% band")
    ax.plot(all_dates, b50, color="#4a9eff", linewidth=1.8, label="50% band (median)")
    ax.plot(all_dates, b05, color="white", linewidth=0.8, linestyle="--", alpha=0.5, label="Long-run 5% and 1% lines (broken)")
    ax.plot(all_dates, b01, color="white", linewidth=0.8, linestyle="--", alpha=0.5)
    ax.fill_between(all_dates, b01, b05, color="#6a4a9a", alpha=0.40, label="Support stated one year ahead: 1% to 5% level")
    ax.fill_between(all_dates, g01, g05, color="#148a50", alpha=0.45, label="Support restated from the last close: 1% to 5% level")
    ax.plot(btc["Date"], btc["Value"], color="white", linewidth=1.0, label="BTC/USD daily close")
    ax.scatter([last_date], [current_price], color="white", s=30, zorder=5, edgecolors="#111", linewidths=0.5)

    ax.set_yscale("log")
    ax.set_xlim(btc["Date"].iloc[0], future_end)
    ax.set_ylim(0.05, 5_000_000)
    ax.xaxis.set_major_locator(mdates.YearLocator(5))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.tick_params(colors="#aaa", labelsize=9)
    ax.set_xlabel("Date", color="#aaa")
    ax.set_ylabel("Price (USD)", color="#aaa")
    for spine in ax.spines.values():
        spine.set_color("#333")
    ax.grid(True, alpha=0.15, color="#444")
    ax.legend(loc="lower left", fontsize=8, frameon=False, labelcolor="white", ncol=2)
    ax.set_title("BTC/USD Power Law Probability Channel, with the support restated\n"
                 "The channel shows where the daily close has sat relative to the power-law trend since 2010.\n"
                 "Its lower lines were broken in November 2026, so the support here is no longer a channel line:\n"
                 "it is the Band Process's own 1% to 5% zone for the close, as stated a year ahead of each date (purple)\n"
                 "and as restated from the last close (green).",
                 color="white", fontsize=11, loc="left", pad=12)
    fig.text(0.98, 0.02, "Chart by: @CarlesMassa", ha="right", color="#9aa6b2", fontsize=9)
    fig.tight_layout()
    out = Path("charts")
    out.mkdir(exist_ok=True)
    fig.savefig(out / jpg_name, dpi=150, facecolor=fig.get_facecolor())
    plt.close()
    print(f"Wrote {jpg_name}")

if __name__ == "__main__":
    render_support_mpl()

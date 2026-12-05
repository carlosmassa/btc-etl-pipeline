"""Load BTC/USD daily closes: Coin Metrics (2010-07-18 .. 2026-05-14) + TradingView CRYPTO:BTCUSD after."""
import os, sys
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
# from tv_tail import START, CLOSES, LIVE_LOW

GENESIS = pd.Timestamp("2009-01-03")


def load():
    d = pd.read_csv(os.path.join(HERE, "btc_prices.csv")).dropna()
    d["Date"] = pd.to_datetime(d["Date"])
    s = d.set_index("Date")["Value"]
    s = s[s.index >= "2010-07-18"]
    closes = s.iloc[:-1]  # completed closes
    live = s.iloc[-1]
    live_date = s.index[-1]
    live_low = live * 0.98  # approximate
    return closes, live_date, live, live_low


def days_since_genesis(idx):
    return np.asarray((pd.DatetimeIndex(idx) - GENESIS).days, dtype=float)

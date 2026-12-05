"""Band Process: support levels for the BTC close at horizon h from an origin date.

1. OLS power-law fit of log10(price) on log10(days since genesis), data up to the origin only.
2. Deviation from the line forecast as AR(1) mean reversion, half-life HL days:
   centre(h) = line(t+h) + phi^h * deviation(t).
3. Tails from the model's own past errors: every in-sample h-step error r[s+h] - phi^h r[s]
   (s+h <= origin, h = 1..HMAX), standardised by the AR(1) error scale sqrt(1 - phi^2h),
   pooled, and rescaled to the target horizon.
4. Line redrawn NDRAW times (moving-block bootstrap of the daily data, 1-year blocks, refit),
   so line uncertainty widens the band, most at long horizons.
5. 1% and 5% quantiles of the (redrawn centre + rescaled past error) mixture.
"""
import numpy as np

HL = 255.0
PHI = 0.5 ** (1.0 / HL)
NDRAW = 200
BLOCK = 365
HMAX = 1826
HSTEP = 3
NZ = 2000  # quantile grid used to compress the pooled error sample


def ols(x, y):
    xm, ym = x.mean(), y.mean()
    b = ((x - xm) * (y - ym)).sum() / ((x - xm) ** 2).sum()
    return ym - b * xm, b


def scale(h):
    return np.sqrt(1.0 - PHI ** (2.0 * np.asarray(h, float)))


class Origin:
    def __init__(self, logd, logp, i, seed=0):
        """logd/logp: full arrays of log10 days and log10 price; i: origin index (inclusive)."""
        rng = np.random.default_rng(seed)
        n = i + 1
        x, y = logd[:n], logp[:n]
        a, b = ols(x, y)
        r = y - (a + b * x)
        self.a, self.b, self.r = a, b, r
        self.y0, self.x0 = y[-1], x[-1]
        # 3. pooled standardised past errors
        hs = np.arange(1, min(HMAX, n - 30) + 1, HSTEP)
        z = np.concatenate([(r[h:] - PHI ** h * r[:-h]) / scale(h) for h in hs])
        self.z = np.quantile(z, (np.arange(NZ) + 0.5) / NZ)
        # 4. redraw the line: moving-block bootstrap of (x, y) days, refit
        L = min(BLOCK, max(30, n // 4))
        nb = n // L + 1
        starts = rng.integers(0, n - L + 1, size=(NDRAW, nb))
        idx = (starts[:, :, None] + np.arange(L)).reshape(NDRAW, -1)[:, :n]
        X, Y = x[idx], y[idx]
        xm, ym = X.mean(1, keepdims=True), Y.mean(1, keepdims=True)
        B = ((X - xm) * (Y - ym)).sum(1) / ((X - xm) ** 2).sum(1)
        self.B = B
        self.A = ym[:, 0] - B * xm[:, 0]

    def centre(self, h, xh):
        return self.A + self.B * xh + PHI ** h * (self.y0 - self.A - self.B * self.x0)

    def levels(self, h, xh, q=(0.01, 0.05)):
        """log10 price quantiles at horizon h days; xh = log10 days since genesis at the target."""
        if h == 0:
            return np.full(len(q), self.y0)
        mix = (self.centre(h, xh)[:, None] + scale(h) * self.z[None, :]).ravel()
        return np.quantile(mix, q)

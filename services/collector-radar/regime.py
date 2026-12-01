"""
services/collector-radar/regime.py

MARKET REGIME & INTRADAY VWAP VOLUME CURVE ENGINE
==================================================
Calculates dynamic Z-Score thresholds and intraday volume multipliers
to adjust baseline anomaly scoring dynamically.
"""


from shared.utils.volatility import REALISED_VOL_KEY, threshold_for

from shared.utils.market_session import eastern_now

class MarketRegime:
    def __init__(self, redis_client):
        self.redis = redis_client

    async def get_dynamic_thresholds(self) -> tuple[float, float]:
        """
        Calculates dynamic alpha and Z-Score threshold based on VIX state.
        Scales Z_threshold dynamically with VIX: Z_th = 3.0 * (VIX / 20.0),
        bounded between 2.5 and 5.0 to prevent false-positive anomaly surges.
        """
        # Measured volatility, not an assumed one.
        #
        # This read `sentinel:macro:vix`, which nothing has ever written: VIX
        # appears in no collector on this platform. The fallback resolved to
        # 20.0 on every call, so the threshold was always 3.0 * (20/20) = 3.0
        # and alpha always 0.10 -- a function documented as scaling with the
        # market that had never once scaled.
        #
        # Realised volatility of the index the platform already records is not
        # VIX; VIX is implied and forward-looking and this is neither. It does
        # move with what the threshold actually cares about, which is whether
        # the session is calm or violent, and it can be measured rather than
        # assumed.
        volatility = None
        try:
            raw = await self.redis.raw.get(REALISED_VOL_KEY)
            if raw:
                volatility = float(raw)
        except (TypeError, ValueError):
            volatility = None
        except Exception:
            volatility = None

        return threshold_for(volatility)

    @staticmethod
    def get_intraday_volume_multiplier() -> float:
        """
        Intraday U-shaped volume curve profile multiplier.
        Market open (09:30 EST) and close (16:00 EST) exhibit elevated volume.
        Normalizes volume expectations across trading hours to eliminate false morning/close anomalies.
        """
        # New York's own clock. Fixed UTC hours were right only in winter: for the eight months of summer time the curve ran an hour
        # late.
        now = eastern_now()
        minute_of_day = now.hour * 60 + now.minute
        open_minute_utc = 9 * 60 + 30   # 09:30 New York
        close_minute_utc = 16 * 60      # 16:00 New York

        if open_minute_utc <= minute_of_day <= close_minute_utc:
            progress = (minute_of_day - open_minute_utc) / (close_minute_utc - open_minute_utc)
            # Quadratic U-shaped volume curve: max at 0.0 and 1.0 (multiplier ~1.8x), min at 0.5 (multiplier ~0.8x)
            multiplier = 1.8 - 3.2 * progress * (1 - progress)
            return max(0.8, min(2.0, round(multiplier, 2)))
        return 1.0

    @staticmethod
    def compute_parkinson_volatility(highs: list[float], lows: list[float]) -> float:
        """
        Delegates Parkinson High-Low Volatility calculation to shared quant_calc library.
        """
        from shared.utils import quant_calc
        vol = quant_calc.parkinson_volatility(highs, lows)
        return max(0.001, round(vol, 6)) if vol > 0 else 0.015
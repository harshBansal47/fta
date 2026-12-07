"""Legacy module name. Real stream lives in fta_data.stream; engine adapter in fta.live_adapters."""
from fta_data.stream import KlineStream, WS_INACTIVITY_WATCHDOG_S, WS_ROLLOVER_AFTER_S  # noqa: F401

# Backward compat alias (stream API; engine adapter is fta.live_adapters.KlineWS)
KlineWS = KlineStream

"""Unit normalization and US EPA AQI conversion utilities (SCHEMA_CONTRACT Section 2)."""

import math
from datetime import datetime, timezone
from typing import Optional, Tuple


# US EPA PM2.5 24h breakpoints in force since 6 May 2024: (C_low, C_high, I_low, I_high, level).
# spark/jobs/speed/rules.py keeps its own copy (it runs without this package); tests/speed/test_rules.py compares them.
_PM25_BREAKPOINTS = [
    (0.0, 9.0, 0, 50, "GOOD"),
    (9.1, 35.4, 51, 100, "MODERATE"),
    (35.5, 55.4, 101, 150, "USG"),
    (55.5, 125.4, 151, 200, "UNHEALTHY"),
    (125.5, 225.4, 201, 300, "VERY_UNHEALTHY"),
    (225.5, 325.4, 301, 500, "HAZARDOUS"),
]


def kmh_to_ms(kmh: Optional[float]) -> Optional[float]:
    """Convert wind speed from km/h to m/s (36 km/h -> 10.0 m/s)."""
    if kmh is None:
        return None
    return round(float(kmh) / 3.6, 4)


def pm25_to_us_epa_aqi(pm25: Optional[float]) -> Tuple[Optional[int], Optional[str]]:
    """Convert PM2.5 concentration (ug/m3) to US EPA AQI and category level."""
    if pm25 is None or pm25 < 0 or pm25 > 1000:
        return None, None
    # EPA truncates to one decimal, it does not round. The epsilon absorbs binary noise (35.5 * 10 = 354.99...).
    c = math.floor(float(pm25) * 10 + 1e-6) / 10
    if c > 325.4:
        return 500, "HAZARDOUS"
    for c_lo, c_hi, i_lo, i_hi, level in _PM25_BREAKPOINTS:
        if c_lo <= c <= c_hi:
            aqi = round(((i_hi - i_lo) / (c_hi - c_lo)) * (c - c_lo) + i_lo)
            return int(aqi), level
    return 500, "HAZARDOUS"


def normalize_waqi_aqi(iaqi_pm25: Optional[float]) -> dict:
    """WAQI iaqi.pm25.v is US EPA AQI, NOT ug/m3 concentration."""
    if iaqi_pm25 is None:
        return {"aqi": None, "pm25": None, "raw_value": None, "raw_unit": "us_epa_aqi"}
    return {
        "aqi": int(round(float(iaqi_pm25))),
        "pm25": None,
        "raw_value": float(iaqi_pm25),
        "raw_unit": "us_epa_aqi",
    }


def build_event_id(station_id: str, event_time_iso: str) -> str:
    """Build deterministic event_id: {station_id_lower}_{epoch_sec_utc}."""
    dt = datetime.fromisoformat(event_time_iso.replace("Z", "+00:00")).astimezone(timezone.utc)
    return f"{station_id.lower()}_{int(dt.timestamp())}"

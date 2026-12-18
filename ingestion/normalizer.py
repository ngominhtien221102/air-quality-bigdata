"""Unit normalization and US EPA AQI conversion utilities (SCHEMA_CONTRACT Section 2)."""

from datetime import datetime, timezone
from typing import Optional, Tuple


# US EPA PM2.5 24h breakpoints: (C_low, C_high, I_low, I_high, level)
_PM25_BREAKPOINTS = [
    (0.0, 12.0, 0, 50, "GOOD"),
    (12.1, 35.4, 51, 100, "MODERATE"),
    (35.5, 55.4, 101, 150, "USG"),
    (55.5, 150.4, 151, 200, "UNHEALTHY"),
    (150.5, 250.4, 201, 300, "VERY_UNHEALTHY"),
    (250.5, 500.4, 301, 500, "HAZARDOUS"),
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
    c = round(float(pm25), 1)
    if c > 500.4:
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

"""Nine public fields only. Source stays in internal aggregation and quality reports."""
import math
from datetime import datetime

from ingestion.normalizer import pm25_to_us_epa_aqi


def serialize(row):
    hour = row["hour_ts"]
    if datetime.strptime(hour, "%Y-%m-%dT%H:00:00Z").strftime("%Y-%m-%dT%H:00:00Z") != hour:
        raise ValueError("noncanonical UTC hour")
    doc = {key:row[key] for key in ("station_id", "country", "city", "region", "hour_ts", "pm25", "pm10")}
    if not 0 <= doc["pm25"] <= 1000 or (doc["pm10"] is not None and
            (not math.isfinite(doc["pm10"]) or doc["pm10"] < 0)):
        raise ValueError("invalid concentration")
    doc["aqi"] = pm25_to_us_epa_aqi(doc["pm25"])[0]
    doc["location"] = {"lat":row["lat"], "lon":row["lon"]}
    return f"{doc['station_id']}_{hour}", doc

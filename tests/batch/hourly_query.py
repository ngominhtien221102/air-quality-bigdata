"""Read-only demo for the precise sandbox index passed on the command line."""
import json
import re
import sys

from hourly_es import request

name = sys.argv[1]
if not re.fullmatch(r"aqi_batch_sandbox_[0-9a-f-]{36}", name):
    raise ValueError("expected a sandbox index")
query = {"size":3, "track_total_hits":True, "sort":["hour_ts"],
         "query":{"term":{"station_id":"VN-HN-001"}},
         "_source":["station_id", "hour_ts", "pm25", "pm10", "aqi", "location"]}
print("documents", request("GET", "/" + name + "/_count")["count"])
print(json.dumps(request("POST", "/" + name + "/_search", query)["hits"], indent=2))

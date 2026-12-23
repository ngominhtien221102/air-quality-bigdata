"""Send metrics and logs to the OpenTelemetry Collector with OTLP/HTTP JSON, standard library only.

The Spark image has Python 3.8 and no OpenTelemetry SDK, so this speaks the OTLP protocol directly.
Sending is best effort: a missing or slow collector never stops the caller.
Nothing is sent unless OTEL_EXPORTER_OTLP_ENDPOINT is set (for example http://127.0.0.1:4318).
"""
import json
import os
import sys
import time
import urllib.request

SEVERITY = {"INFO": 9, "WARN": 13, "ERROR": 17}


def _attributes(values):
    out = []
    for key, value in (values or {}).items():
        if isinstance(value, bool):
            typed = {"boolValue": value}
        elif isinstance(value, int):
            typed = {"intValue": str(value)}
        elif isinstance(value, float):
            typed = {"doubleValue": value}
        else:
            typed = {"stringValue": str(value)}
        out.append({"key": key, "value": typed})
    return out


class Telemetry:
    def __init__(self, service, endpoint=None, timeout=3.0):
        self.service = service
        self.endpoint = (endpoint if endpoint is not None
                         else os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")).rstrip("/")
        self.timeout = timeout
        self._warned = False

    def metrics(self, points):
        """points: iterable of (name, value, attributes). Values that are None are skipped."""
        now = str(time.time_ns())
        grouped = {}
        for name, value, attributes in points:
            if value is None:
                continue
            grouped.setdefault(name, []).append(
                {"timeUnixNano": now, "asDouble": float(value), "attributes": _attributes(attributes)})
        if not grouped:
            return True
        metrics = [{"name": name, "gauge": {"dataPoints": data}} for name, data in grouped.items()]
        return self._post("metrics", {"resourceMetrics": [{
            "resource": self._resource(), "scopeMetrics": [{"scope": {"name": "airquality"}, "metrics": metrics}]}]})

    def log(self, severity, text, attributes=None):
        now = str(time.time_ns())
        record = {"timeUnixNano": now, "observedTimeUnixNano": now, "severityText": severity,
                  "severityNumber": SEVERITY[severity], "body": {"stringValue": text},
                  "attributes": _attributes(attributes)}
        return self._post("logs", {"resourceLogs": [{
            "resource": self._resource(), "scopeLogs": [{"scope": {"name": "airquality"}, "logRecords": [record]}]}]})

    def _resource(self):
        return {"attributes": _attributes({"service.name": self.service})}

    def _post(self, signal, body):
        if not self.endpoint:
            return False
        request = urllib.request.Request(f"{self.endpoint}/v1/{signal}", json.dumps(body).encode("utf-8"),
                                         {"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=self.timeout):
                pass
            self._warned = False
            return True
        except Exception as exc:
            if not self._warned:  # one line per outage, not one per send
                print(f"[otel] cannot send {signal} to {self.endpoint}: {exc}", file=sys.stderr, flush=True)
                self._warned = True
            return False

"""Speed Layer health as OpenTelemetry metrics.

Spark keeps its Kafka position in its own checkpoints, so consumer-group lag never shows it.
Each query's own progress report is the reliable source.
"""
import datetime as dt
import math

RUNNING, STOPPED, FAILED = 1, 0, -1


def _number(value):
    """Float, or None when missing or NaN (Spark reports NaN rates, which are not valid JSON)."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _age(stamp, now):
    if not stamp:
        return None
    then = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    return None if then.year < 2000 else (now - then).total_seconds()  # 1970 = watermark not set yet


def query_points(name, progress, now):
    """Metric points for one query, from StreamingQuery.lastProgress (None before the first batch)."""
    attributes = {"query": name}
    points = [("aq.stream.running", RUNNING, attributes)]
    if not progress:
        return points
    sources = progress.get("sources") or [{}]
    state = (progress.get("stateOperators") or [{}])[0]
    values = {
        "aq.stream.offsets_behind": (sources[0].get("metrics") or {}).get("maxOffsetsBehindLatest"),
        "aq.stream.input_rate": progress.get("inputRowsPerSecond"),
        "aq.stream.processed_rate": progress.get("processedRowsPerSecond"),
        "aq.stream.batch_seconds": (_number((progress.get("durationMs") or {}).get("triggerExecution")) or 0) / 1000,
        "aq.stream.progress_age_seconds": _age(progress.get("timestamp"), now),
        "aq.stream.watermark_age_seconds": _age((progress.get("eventTime") or {}).get("watermark"), now),
        "aq.stream.state_rows": state.get("numRowsTotal"),
        "aq.stream.late_rows": state.get("numRowsDroppedByWatermark"),
    }
    return points + [(metric, _number(value), attributes) for metric, value in values.items()]


class StreamReporter:
    def __init__(self, telemetry, totals):
        self.telemetry = telemetry
        self.totals = totals  # running count of records per reason, updated by speed_quality
        self.sent = {}

    def report(self, queries, failures=None):
        """`failures`: failures per query name in the last 10 minutes, from the supervisor."""
        now = dt.datetime.now(dt.timezone.utc)
        points = [("aq.stream.recent_failures", count, {"query": name}) for name, count in (failures or {}).items()]
        for q in queries:
            points += query_points(q.name, q.lastProgress, now)
        totals = dict(self.totals)
        points += [("aq.stream.records", count - self.sent.get(reason, 0), {"reason": reason})
                   for reason, count in totals.items()]
        if self.telemetry.metrics(points):
            self.sent = totals  # after a failed send the difference is carried to the next one

    def failed(self, name, reason):
        """One query failed and will be restarted. The log line shows on the dashboard."""
        self.telemetry.log("ERROR", f"query {name} failed, restarting it: {reason}"[:2000], {"query": name})

    def ended(self, names, state, reason=None):
        self.telemetry.metrics([("aq.stream.running", state, {"query": name}) for name in names])
        if reason:
            self.telemetry.log("ERROR", reason)

import datetime as dt
import math

RUNNING, STOPPED, FAILED = 1, 0, -1


def _number(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _age(stamp, now):
    if not stamp:
        return None
    then = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    return None if then.year < 2000 else (now - then).total_seconds()


def query_points(name, progress, now):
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
        self.totals = totals
        self.sent = {}

    def report(self, queries, failures=None):
        now = dt.datetime.now(dt.timezone.utc)
        points = [("aq.stream.recent_failures", count, {"query": name}) for name, count in (failures or {}).items()]
        for q in queries:
            points += query_points(q.name, q.lastProgress, now)
        totals = dict(self.totals)
        points += [("aq.stream.records", count - self.sent.get(reason, 0), {"reason": reason})
                   for reason, count in totals.items()]
        if self.telemetry.metrics(points):
            self.sent = totals

    def failed(self, name, reason):
        self.telemetry.log("ERROR", f"query {name} failed, restarting it: {reason}"[:2000], {"query": name})

    def ended(self, names, state, reason=None):
        self.telemetry.metrics([("aq.stream.running", state, {"query": name}) for name in names])
        if reason:
            self.telemetry.log("ERROR", reason)

"""Keeps the streaming queries running: a failed query is started again from its checkpoint.

A short outage of Kafka or HDFS stops a Spark query for good. The checkpoint holds its Kafka position, so
starting it again continues where it stopped. If a query keeps failing, the job exits and Docker starts a new one
(service speed-layer in docker-compose.yml).
"""
import time

FIRST_PAUSE, MAX_PAUSE = 5, 60   # seconds before a restart, doubled after each failure in a row
HEALTHY_AFTER = 300              # seconds without a failure that make the count start again
MAX_FAILURES = 8                 # failures in a row before giving up (about 5 minutes)
RECENT = 600


def brief(reason):
    """The line that names the cause: Py4J puts "An error occurred while calling o12.start." above it."""
    lines = [line.strip(" :\t") for line in str(reason).splitlines() if line.strip(" :\t")]
    if len(lines) > 1 and lines[0].startswith("An error occurred while calling"):
        lines = lines[1:]
    return lines[0] if lines else type(reason).__name__


class Supervisor:
    def __init__(self, starters, log, on_failure=lambda name, reason: None, clock=time.monotonic):
        """starters: {query name: function that starts the query and returns it}."""
        self.starters = starters
        self.log = log
        self.on_failure = on_failure
        self.clock = clock
        self.queries = {}
        self.failures = {name: [] for name in starters}   # times of recent failures
        self.in_a_row = {name: 0 for name in starters}
        self.due = {}                                     # name -> time of the next start
        self.gave_up = None

    @property
    def names(self):
        return list(self.starters)

    def start(self):
        for name, starter in self.starters.items():
            self.queries[name] = starter()

    def running(self):
        return list(self.queries.values())

    def recent_failures(self):
        now = self.clock()
        return {name: sum(now - t < RECENT for t in times) for name, times in self.failures.items()}

    def check(self):
        """Call every few seconds. Restarts what is down; returns False when a query cannot be kept alive."""
        now = self.clock()
        for name, query in list(self.queries.items()):
            if not query.isActive:
                del self.queries[name]
                self._failed(name, query.exception() or "stopped without an error", now)
        for name, when in list(self.due.items()):
            if now >= when and not self.gave_up:
                del self.due[name]
                try:
                    self.queries[name] = self.starters[name]()
                    self.log(f"query {name} restarted")
                except Exception as exc:  # e.g. HDFS still down
                    self._failed(name, exc, now)
        return self.gave_up is None

    def _failed(self, name, reason, now):
        reason = brief(reason)
        times = self.failures[name]
        if times and now - times[-1] > HEALTHY_AFTER:
            self.in_a_row[name] = 0
        self.failures[name] = [t for t in times if now - t < RECENT] + [now]
        self.in_a_row[name] += 1
        self.log(f"query {name} failed ({self.in_a_row[name]} in a row): {reason}")
        self.on_failure(name, reason)
        if self.in_a_row[name] >= MAX_FAILURES:
            self.gave_up = f"query {name} failed {MAX_FAILURES} times in a row: {reason}"[:2000]
            return
        pause = min(FIRST_PAUSE * 2 ** (self.in_a_row[name] - 1), MAX_PAUSE)
        self.due[name] = now + pause

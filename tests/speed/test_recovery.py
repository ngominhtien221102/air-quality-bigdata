"""The speed layer survives outages: queries restart, Elasticsearch writes wait. No Spark needed."""
import http.client
import sys
import urllib.error
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark" / "jobs"))

from es_sink import EsUnavailable  # noqa: E402
from speed import sinks  # noqa: E402
from speed.supervisor import MAX_FAILURES, Supervisor, brief  # noqa: E402


class Query:
    def __init__(self):
        self.isActive = True

    def exception(self):
        return "Kafka is gone"


class World:
    def __init__(self):
        self.now, self.started, self.broken, self.failures = 0, 0, False, []
        self.supervisor = Supervisor({"windows": self.start}, lambda text: None,
                                     lambda name, reason: self.failures.append(name), lambda: self.now)
        self.supervisor.start()

    def start(self):
        if self.broken:
            raise OSError("HDFS is down")
        self.started += 1
        return Query()

    def fail(self):
        self.supervisor.queries["windows"].isActive = False
        return self.supervisor.check()


def test_failed_query_is_restarted_after_a_pause():
    w = World()
    assert w.supervisor.check() and w.started == 1
    assert w.fail() and w.started == 1 and w.failures == ["windows"]
    w.now = 4
    assert w.supervisor.check() and w.started == 1
    w.now = 5
    assert w.supervisor.check() and w.started == 2
    assert w.supervisor.recent_failures() == {"windows": 1}
    w.now = 2000
    assert w.supervisor.recent_failures() == {"windows": 0}


def test_start_that_fails_counts_too_and_gives_up():
    w = World()
    w.broken = True
    alive = w.fail()
    while alive:
        w.now += 60
        alive = w.supervisor.check()
    assert len(w.failures) == MAX_FAILURES and "HDFS is down" in w.supervisor.gave_up


def test_rare_failures_never_give_up():
    w = World()
    for _ in range(3 * MAX_FAILURES):
        assert w.fail()
        w.now += 5
        assert w.supervisor.check()
        w.now += 400
    assert w.started == 1 + 3 * MAX_FAILURES


def client(monkeypatch, answers):
    waits, clock = [], [0.0]
    monkeypatch.setattr(sinks.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    monkeypatch.setattr(sinks.time, "monotonic", lambda: clock[0])

    def call():
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    es = sinks.EsClient("http://es", "x", on_wait=lambda waited, exc: waits.append(waited), max_pause=4)
    return es, call, waits


def http_error(code):
    return urllib.error.HTTPError("http://es", code, "x", {}, None)


def test_writes_wait_until_elasticsearch_is_back(monkeypatch):
    down = [urllib.error.URLError("refused"), EsUnavailable("503"), http_error(503), http.client.RemoteDisconnected(),
            http_error(401)]
    es, call, waits = client(monkeypatch, down + ["ok"])
    assert es.patiently(call) == "ok"
    assert waits == [0, 1, 3, 7, 11]


@pytest.mark.parametrize("error", [http_error(400), RuntimeError("mapper_parsing_exception"), KeyError("x")])
def test_bad_data_is_not_retried(monkeypatch, error):
    es, call, waits = client(monkeypatch, [error, "ok"])
    with pytest.raises(type(error)):
        es.patiently(call)
    assert waits == []


def test_wrong_password_is_reported_after_the_grace_period(monkeypatch):
    es, call, _ = client(monkeypatch, [http_error(401)] * 200)
    with pytest.raises(urllib.error.HTTPError):
        es.patiently(call)


def test_failure_message_names_the_cause():
    py4j = "An error occurred while calling o12.start.\n: java.net.UnknownHostException: namenode\n\tat x"
    assert brief(OSError(py4j)) == "java.net.UnknownHostException: namenode"
    assert brief("Kafka is gone") == "Kafka is gone"
    assert brief(ValueError()) == "ValueError"

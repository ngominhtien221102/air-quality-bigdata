"""Driver-side sinks for the Speed Layer (Spark image has Python 3.8 without requests/psycopg2).

- Elasticsearch: urllib `_bulk` via es_sink._send_bulk_batch (retry/backoff) and `_mget`.
- Kafka: a tiny DataFrame written with the spark-sql-kafka connector.
- PostgreSQL: JDBC through the JVM (Spark JDBC cannot upsert) with INSERT ... ON CONFLICT DO UPDATE.
"""
import base64
import http.client
import json
import time
import urllib.error
import urllib.request
from typing import Callable, Dict, Iterable, List, Optional

from es_sink import _RETRYABLE_HTTP, EsUnavailable, _send_bulk_batch

LOGIN_GRACE_SEC = 120  # Elasticsearch can refuse valid logins for a moment while it starts


def temporary(exc: Exception, waited: float) -> bool:
    """True if Elasticsearch is only unreachable or starting, so waiting helps. Bad data or a bad mapping is not."""
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in _RETRYABLE_HTTP or (exc.code == 401 and waited < LOGIN_GRACE_SEC)
    if isinstance(exc, RuntimeError) and "HTTP 401" in str(exc):
        return waited < LOGIN_GRACE_SEC
    return isinstance(exc, (EsUnavailable, OSError, http.client.HTTPException))


class EsClient:
    """Waits while Elasticsearch is down. The micro-batch stays open meanwhile and new messages stay in Kafka,
    so nothing is lost and the streaming query does not die. `on_wait(seconds, error)` is called on each retry."""

    def __init__(self, url: str, password: str, user: str = "elastic",
                 on_wait: Optional[Callable[[float, Exception], None]] = None, max_pause: float = 30.0):
        self.url = url.rstrip("/")
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
        self.on_wait = on_wait or (lambda waited, exc: None)
        self.max_pause = max_pause

    def patiently(self, call: Callable):
        started, pause = time.monotonic(), 1.0
        while True:
            try:
                return call()
            except Exception as exc:
                waited = time.monotonic() - started
                if not temporary(exc, waited):
                    raise
                self.on_wait(waited, exc)
            time.sleep(pause)
            pause = min(pause * 2, self.max_pause)

    def bulk(self, index: str, docs: List[dict], id_field: str, batch_size: int = 500) -> int:
        pairs = [(d[id_field], d) for d in docs]
        for i in range(0, len(pairs), batch_size):
            self.patiently(lambda: _send_bulk_batch(pairs[i:i + batch_size], index, self.url, self.auth))
        return len(pairs)

    def mget(self, index: str, ids: Iterable[str], fields: Optional[List[str]] = None) -> Dict[str, dict]:
        ids = list(ids)
        return self.patiently(lambda: self._mget(index, ids, fields)) if ids else {}

    def ensure_mapping(self, index: str, properties: dict) -> str:
        return self.patiently(lambda: self._ensure_mapping(index, properties))

    def _mget(self, index: str, ids: Iterable[str], fields: Optional[List[str]] = None) -> Dict[str, dict]:
        body = {"ids": list(ids)}
        path = f"{self.url}/{index}/_mget"
        if fields:
            path += "?_source_includes=" + ",".join(fields)
        req = urllib.request.Request(path, data=json.dumps(body).encode("utf-8"), method="POST",
                                     headers={"Authorization": self.auth, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                res = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:  # index not created yet
                return {}
            raise
        return {d["_id"]: d.get("_source", {}) for d in res.get("docs", []) if d.get("found")}

    def _ensure_mapping(self, index: str, properties: dict) -> str:
        """Create `index` with these field types, or add them to an existing index.

        Returns "created", "updated" or "conflict: ..." (a field already exists with another type;
        ES cannot change it in place, the index must be deleted and rebuilt).
        """
        def put(path: str, body: dict):
            req = urllib.request.Request(f"{self.url}/{path}", data=json.dumps(body).encode("utf-8"), method="PUT",
                                         headers={"Authorization": self.auth, "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=30):
                pass

        try:
            put(index, {"mappings": {"properties": properties}})
            return "created"
        except urllib.error.HTTPError as exc:
            if exc.code != 400 or "resource_already_exists" not in exc.read().decode("utf-8", "replace"):
                raise
        try:
            put(f"{index}/_mapping", {"properties": properties})
            return "updated"
        except urllib.error.HTTPError as exc:
            if exc.code != 400:
                raise
            return "conflict: " + exc.read().decode("utf-8", "replace")[:300]


def publish_kafka(spark, bootstrap: str, topic: str, alerts: List[dict]) -> int:
    if not alerts:
        return 0
    rows = [(a["station_id"], json.dumps(a, ensure_ascii=False)) for a in alerts]
    (spark.createDataFrame(rows, "key string, value string")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .save())
    return len(rows)


PG_UPSERT = """
INSERT INTO alerts (alert_id, station_id, country, city, lat, lon, window_start, window_end, detected_at,
                    alert_type, severity, metric, observed_value, baseline_mean, baseline_std, z_score, aqi,
                    is_simulated, message)
VALUES (?, ?, ?, ?, CAST(? AS DOUBLE PRECISION), CAST(? AS DOUBLE PRECISION), CAST(? AS TIMESTAMPTZ),
        CAST(? AS TIMESTAMPTZ), CAST(? AS TIMESTAMPTZ), ?, ?, ?, CAST(? AS DOUBLE PRECISION),
        CAST(? AS DOUBLE PRECISION), CAST(? AS DOUBLE PRECISION), CAST(? AS DOUBLE PRECISION),
        CAST(? AS INTEGER), CAST(? AS BOOLEAN), ?)
ON CONFLICT (alert_id) DO UPDATE SET
    severity       = EXCLUDED.severity,
    observed_value = EXCLUDED.observed_value,
    baseline_mean  = EXCLUDED.baseline_mean,
    baseline_std   = EXCLUDED.baseline_std,
    z_score        = EXCLUDED.z_score,
    aqi            = EXCLUDED.aqi,
    message        = EXCLUDED.message,
    detected_at    = LEAST(alerts.detected_at, EXCLUDED.detected_at)
"""


class PgAlertSink:
    def __init__(self, spark, jdbc_url: str, user: str, password: str):
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.user = user
        self.password = password

    def _connect(self):
        jvm = self.spark._jvm
        # Jars from --packages live in Spark's context class loader, which DriverManager does not see.
        loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
        no_args = self.spark.sparkContext._gateway.new_array(jvm.java.lang.Class, 0)
        driver = loader.loadClass("org.postgresql.Driver").getDeclaredConstructor(no_args) \
            .newInstance(self.spark.sparkContext._gateway.new_array(jvm.java.lang.Object, 0))
        props = jvm.java.util.Properties()
        if self.user:
            props.setProperty("user", self.user)
        if self.password:
            props.setProperty("password", self.password)
        conn = driver.connect(self.jdbc_url, props)
        if conn is None:
            raise RuntimeError("PostgreSQL driver rejected the JDBC URL")
        return conn

    def upsert(self, rows: List[tuple]) -> int:
        if not rows:
            return 0
        varchar = self.spark._jvm.java.sql.Types.VARCHAR
        conn = self._connect()
        try:
            conn.setAutoCommit(False)
            stmt = conn.prepareStatement(PG_UPSERT)
            for row in rows:
                for i, v in enumerate(row, start=1):
                    if v is None:
                        stmt.setNull(i, varchar)
                    elif isinstance(v, bool):
                        stmt.setString(i, "true" if v else "false")
                    else:
                        stmt.setString(i, str(v))
                stmt.addBatch()
            stmt.executeBatch()
            conn.commit()
            stmt.close()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return len(rows)

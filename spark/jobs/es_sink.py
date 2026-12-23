"""Reusable Spark -> Elasticsearch 8.17 Bulk HTTP writer with batching and retry.

Designed for both Batch (foreachPartition) and Structured Streaming (foreachBatch):
  - Splits each partition into bounded chunks (default batch_size=500) to avoid OOM/413.
  - Defaults to refresh=False for high throughput (set refresh=True only for tests).
  - Retries HTTP 429/502/503/504, transient network errors, and per-item 429/503 bulk rejections
    with exponential backoff.
"""

import base64
import json
import os
import time
import urllib.error
import urllib.request
from typing import Callable, Iterable, Optional

_RETRYABLE_HTTP = {429, 500, 502, 503, 504}


class EsUnavailable(RuntimeError):
    """Elasticsearch is down, starting or overloaded: the same request can succeed later."""


def _send_bulk_batch(
    docs_with_ids: list,
    index_name: str,
    es_url: str,
    auth_header: str,
    refresh: bool = False,
    max_retries: int = 4,
    base_backoff: float = 0.5,
) -> None:
    pending = list(docs_with_ids)
    url = f"{es_url.rstrip('/')}/_bulk" + ("?refresh=true" if refresh else "")

    for attempt in range(max_retries + 1):
        lines = []
        for doc_id, doc in pending:
            action = {"_index": index_name}
            if doc_id is not None:
                action["_id"] = str(doc_id)
            lines.append(json.dumps({"index": action}, ensure_ascii=False))
            lines.append(json.dumps(doc, ensure_ascii=False))
        body = ("\n".join(lines) + "\n").encode("utf-8")

        req = urllib.request.Request(
            url,
            data=body,
            headers={"Authorization": auth_header, "Content-Type": "application/x-ndjson"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                result = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code in _RETRYABLE_HTTP and attempt < max_retries:
                time.sleep(base_backoff * (2 ** attempt))
                continue
            err_body = exc.read().decode("utf-8", errors="replace")
            error = EsUnavailable if exc.code in _RETRYABLE_HTTP else RuntimeError
            raise error(f"ES _bulk HTTP {exc.code}: {err_body}") from exc
        except Exception as exc:
            if attempt < max_retries:
                time.sleep(base_backoff * (2 ** attempt))
                continue
            raise EsUnavailable(f"ES _bulk request failed after {max_retries + 1} attempts: {exc}") from exc

        if not result.get("errors"):
            return

        # Separate retryable item errors (429/503) from permanent mapping/schema errors
        retry_items = []
        fatal_errors = []
        for item_pair, item_res in zip(pending, result.get("items", [])):
            idx_res = item_res.get("index", {})
            if "error" not in idx_res:
                continue
            status = idx_res.get("status", 0)
            if status in _RETRYABLE_HTTP:
                retry_items.append(item_pair)
            else:
                fatal_errors.append(idx_res)

        if fatal_errors:
            raise RuntimeError(f"ES _bulk permanent item errors (first 3): {fatal_errors[:3]}")
        if not retry_items:
            return
        if attempt >= max_retries:
            raise EsUnavailable(f"ES _bulk failed after retries for {len(retry_items)} items")
        pending = retry_items
        time.sleep(base_backoff * (2 ** attempt))


def write_partition_to_es(
    rows_iter: Iterable,
    index_name: str,
    to_doc_fn: Callable,
    id_field: Optional[str] = None,
    es_url: Optional[str] = None,
    es_password: Optional[str] = None,
    batch_size: int = 500,
    refresh: bool = False,
    max_retries: int = 4,
) -> None:
    """Write a Spark partition iterator into Elasticsearch in bounded bulk batches with retry."""
    resolved_url = (es_url or os.environ.get("ES_URL", "http://elasticsearch:9200")).rstrip("/")
    resolved_pass = es_password if es_password is not None else os.environ.get("ELASTIC_PASSWORD", "changeme")
    auth_header = "Basic " + base64.b64encode(f"elastic:{resolved_pass}".encode("utf-8")).decode("ascii")

    batch = []
    for row in rows_iter:
        doc = to_doc_fn(row)
        doc_id = doc.get(id_field) if id_field else None
        batch.append((doc_id, doc))
        if len(batch) >= batch_size:
            _send_bulk_batch(batch, index_name, resolved_url, auth_header, refresh=refresh, max_retries=max_retries)
            batch = []
    if batch:
        _send_bulk_batch(batch, index_name, resolved_url, auth_header, refresh=refresh, max_retries=max_retries)

from __future__ import annotations

import json
import math
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Sequence

TIMINGS_SCHEMA_VERSION = 1
DEFAULT_REDISPATCH_SECONDS = 120.0
DEFAULT_HEARTBEAT_TIMEOUT_SECONDS = 60.0
DEFAULT_PROGRESS_NOTICE_SECONDS = 30.0
DEFAULT_STALE_ALERT_SECONDS = 180.0
DEFAULT_MAX_REDISPATCH_ATTEMPTS = 1
DEFAULT_SLOW_STAGE_SECONDS = 60.0
DEFAULT_CHAT_QUEUE_MAX_PENDING = 8
DEFAULT_CHAT_QUEUE_TTL_SECONDS = 600.0

_INFLIGHT_STATES = ("dispatched", "running", "stalled")

_STAGE_DEFINITIONS: tuple[tuple[str, str, str], ...] = (
    ("event_to_claim", "event_at", "claim_at"),
    ("claim_to_dispatch", "claim_at", "dispatch_at"),
    ("dispatch_to_worker_start", "dispatch_at", "worker_start_at"),
    ("worker_start_to_send", "worker_start_at", "send_at"),
    ("end_to_end", "event_at", "send_at"),
)


def _now(now: float | None) -> float:
    return float(time.time()) if now is None else float(now)


def _valid_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    if not math.isfinite(result):
        return None
    return result


def _percentile(values: Sequence[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * (percentile / 100.0)
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return ordered[int(rank)]
    weight = rank - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


class InflightTracker:
    """Per-message atomic 0600 JSON state tracker for in-flight work."""

    def __init__(self, inflight_dir: Path | str) -> None:
        self.inflight_dir = Path(inflight_dir)
        self._lock = threading.RLock()

    def _path(self, message_id: str) -> Path:
        return self.inflight_dir / f"{message_id}.json"

    def _read(self, message_id: str) -> dict[str, Any] | None:
        path = self._path(message_id)
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except OSError:
            return None
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(data, dict):
            return None
        return data

    def _write(self, message_id: str, record: dict[str, Any]) -> None:
        self.inflight_dir.mkdir(parents=True, exist_ok=True)
        path = self._path(message_id)
        payload = json.dumps(record, ensure_ascii=False, sort_keys=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{message_id}.json.",
            suffix=".tmp",
            dir=str(self.inflight_dir),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, path)
            os.chmod(path, 0o600)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def mark_dispatched(
        self,
        message_id: str,
        *,
        chat_id: str,
        chat_type: str = "p2p",
        attempt: int = 1,
        now: float | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        ts = _now(now)
        record: dict[str, Any] = {
            "message_id": message_id,
            "chat_id": chat_id,
            "chat_type": chat_type,
            "state": "dispatched",
            "attempt": int(attempt),
            "dispatched_at": ts,
            "started_at": None,
            "heartbeat_at": None,
            "worker_id": "",
            "meta": dict(meta) if meta else {},
            "created_at": ts,
            "updated_at": ts,
        }
        with self._lock:
            self._write(message_id, record)
        return record

    def ack_worker_start(
        self,
        message_id: str,
        *,
        worker_id: str = "",
        now: float | None = None,
    ) -> dict[str, Any] | None:
        ts = _now(now)
        with self._lock:
            record = self._read(message_id)
            if record is None:
                return None
            record["state"] = "running"
            record["started_at"] = ts
            record["heartbeat_at"] = ts
            if worker_id:
                record["worker_id"] = worker_id
            else:
                record.setdefault("worker_id", "")
            record.pop("stalled_at", None)
            record.pop("stall_reason", None)
            record["updated_at"] = ts
            self._write(message_id, record)
            return record

    def update_heartbeat(
        self,
        message_id: str,
        *,
        worker_id: str = "",
        now: float | None = None,
    ) -> dict[str, Any] | None:
        ts = _now(now)
        with self._lock:
            record = self._read(message_id)
            if record is None:
                return None
            record["heartbeat_at"] = ts
            if worker_id:
                record["worker_id"] = worker_id
            record["updated_at"] = ts
            self._write(message_id, record)
            return record

    def mark_stalled(
        self,
        message_id: str,
        *,
        reason: str = "",
        now: float | None = None,
    ) -> dict[str, Any] | None:
        ts = _now(now)
        with self._lock:
            record = self._read(message_id)
            if record is None:
                return None
            record["state"] = "stalled"
            record["stalled_at"] = ts
            record["stall_reason"] = reason
            record["updated_at"] = ts
            self._write(message_id, record)
            return record

    def get(self, message_id: str) -> dict[str, Any] | None:
        with self._lock:
            return self._read(message_id)

    def clear(self, message_id: str) -> None:
        with self._lock:
            try:
                self._path(message_id).unlink()
            except FileNotFoundError:
                return
            except OSError:
                return

    def evaluate(
        self,
        message_id: str,
        *,
        now: float | None = None,
        redispatch_seconds: float = DEFAULT_REDISPATCH_SECONDS,
        heartbeat_timeout: float = DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        ts = _now(now)
        with self._lock:
            record = self._read(message_id)
        if record is None:
            return {
                "state": "missing",
                "needs_redispatch": True,
                "reason": "no_inflight_record",
                "attempt": 0,
                "redispatch_count": 0,
                "record": None,
            }

        state = str(record.get("state") or "dispatched")
        attempt = record.get("attempt", 1)
        try:
            attempt = int(attempt)
        except (TypeError, ValueError):
            attempt = 1
        redispatch_count = max(0, attempt - 1)

        if state == "dispatched":
            dispatched_at = _valid_number(record.get("dispatched_at"))
            if dispatched_at is not None and (ts - dispatched_at) >= float(redispatch_seconds):
                return {
                    "state": "stalled",
                    "needs_redispatch": True,
                    "reason": "worker_start_timeout",
                    "attempt": attempt,
                    "redispatch_count": redispatch_count,
                    "record": record,
                }
            return {
                "state": "dispatched",
                "needs_redispatch": False,
                "reason": "",
                "attempt": attempt,
                "redispatch_count": redispatch_count,
                "record": record,
            }

        if state == "running":
            heartbeat_at = _valid_number(record.get("heartbeat_at"))
            if heartbeat_at is None:
                heartbeat_at = _valid_number(record.get("started_at"))
            if heartbeat_at is not None and (ts - heartbeat_at) >= float(heartbeat_timeout):
                return {
                    "state": "stalled",
                    "needs_redispatch": True,
                    "reason": "worker_heartbeat_timeout",
                    "attempt": attempt,
                    "redispatch_count": redispatch_count,
                    "record": record,
                }
            return {
                "state": "running",
                "needs_redispatch": False,
                "reason": "",
                "attempt": attempt,
                "redispatch_count": redispatch_count,
                "record": record,
            }

        if state == "stalled":
            reason = str(record.get("stall_reason") or "marked_stalled")
            return {
                "state": "stalled",
                "needs_redispatch": True,
                "reason": reason,
                "attempt": attempt,
                "redispatch_count": redispatch_count,
                "record": record,
            }

        return {
            "state": state,
            "needs_redispatch": False,
            "reason": "",
            "attempt": attempt,
            "redispatch_count": redispatch_count,
            "record": record,
        }


class ChatSerialQueue:
    """Per-chat bounded FIFO queue with TTL-based expiry."""

    def __init__(
        self,
        max_pending: int = DEFAULT_CHAT_QUEUE_MAX_PENDING,
        ttl_seconds: float = DEFAULT_CHAT_QUEUE_TTL_SECONDS,
    ) -> None:
        self.max_pending = int(max_pending)
        self.ttl_seconds = float(ttl_seconds)
        self._queues: dict[str, list[dict[str, Any]]] = {}
        self._lock = threading.RLock()

    def _prune_locked(self, chat_id: str, ts: float) -> list[dict[str, Any]]:
        queue = self._queues.get(chat_id)
        if not queue:
            if chat_id in self._queues:
                del self._queues[chat_id]
            return []
        kept: list[dict[str, Any]] = []
        for item in queue:
            enqueued_at = _valid_number(item.get("enqueued_at"))
            if enqueued_at is not None and (ts - enqueued_at) > self.ttl_seconds:
                continue
            kept.append(item)
        if kept:
            self._queues[chat_id] = kept
        else:
            self._queues.pop(chat_id, None)
        return kept

    def enqueue(
        self,
        chat_id: str,
        event: dict[str, Any],
        *,
        now: float | None = None,
    ) -> tuple[bool, int]:
        ts = _now(now)
        with self._lock:
            queue = self._prune_locked(chat_id, ts)
            current_len = len(queue)
            if current_len >= self.max_pending:
                return (False, current_len)
            updated = list(queue)
            updated.append({"event": event, "enqueued_at": ts})
            self._queues[chat_id] = updated
            return (True, len(updated))

    def pending_count(self, chat_id: str, *, now: float | None = None) -> int:
        ts = _now(now)
        with self._lock:
            return len(self._prune_locked(chat_id, ts))

    def drain(self, chat_id: str, *, now: float | None = None) -> list[dict[str, Any]]:
        ts = _now(now)
        with self._lock:
            items = self._queues.pop(chat_id, [])
            events: list[dict[str, Any]] = []
            for item in items:
                enqueued_at = _valid_number(item.get("enqueued_at"))
                if enqueued_at is not None and (ts - enqueued_at) > self.ttl_seconds:
                    continue
                event = item.get("event")
                if isinstance(event, dict):
                    events.append(event)
            return events

    def clear(self, chat_id: str) -> list[dict[str, Any]]:
        with self._lock:
            items = self._queues.pop(chat_id, [])
            events: list[dict[str, Any]] = []
            for item in items:
                event = item.get("event")
                if isinstance(event, dict):
                    events.append(event)
            return events


def compute_stage_latency_stats(
    samples: Sequence[dict[str, Any]],
    *,
    slow_threshold: float = DEFAULT_SLOW_STAGE_SECONDS,
) -> dict[str, Any]:
    total_samples = len(samples)
    durations: dict[str, list[float]] = {name: [] for name, _, _ in _STAGE_DEFINITIONS}
    missing: dict[str, int] = {name: 0 for name, _, _ in _STAGE_DEFINITIONS}

    for sample in samples:
        record = sample if isinstance(sample, dict) else {}
        for stage_name, start_key, end_key in _STAGE_DEFINITIONS:
            start_value = _valid_number(record.get(start_key))
            end_value = _valid_number(record.get(end_key))
            if start_value is None or end_value is None:
                missing[stage_name] += 1
                continue
            delta = end_value - start_value
            if delta < 0:
                missing[stage_name] += 1
                continue
            durations[stage_name].append(delta)

    result: dict[str, Any] = {}
    slow_stages: list[str] = []
    for stage_name, _, _ in _STAGE_DEFINITIONS:
        values = durations[stage_name]
        count = len(values)
        p50 = _percentile(values, 50.0) if values else None
        p95 = _percentile(values, 95.0) if values else None
        max_value = max(values) if values else None
        slow = (
            (p95 is not None and p95 > slow_threshold)
            or (max_value is not None and max_value > slow_threshold)
        )
        if slow:
            slow_stages.append(stage_name)
        result[stage_name] = {
            "count": count,
            "missing_count": missing[stage_name],
            "p50": p50,
            "p95": p95,
            "max": max_value,
            "slow": slow,
        }

    result["slow_stages"] = slow_stages
    result["total_samples"] = total_samples
    return result

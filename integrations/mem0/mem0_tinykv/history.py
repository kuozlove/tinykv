from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .client import TinyKVClient


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _json_dumps(value: Dict[str, Any]) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _json_loads(value: bytes) -> Dict[str, Any]:
    return json.loads(value.decode("utf-8"))


class TinyKVHistoryManager:
    """Drop-in replacement for mem0.memory.storage.SQLiteManager.

    History records are indexed by memory_id; messages are indexed by an
    opaque digest of session_scope. RawKV prefix scans provide history and
    recent-message queries. Every record has a unique id, so concurrent
    writers never update the same key.
    """

    def __init__(self, db_path: str = ":memory:"):
        if db_path and db_path.startswith("tinykv://"):
            self.client = TinyKVClient.from_dsn(db_path)
        else:
            namespace = os.getenv("MEM0_TINYKV_NAMESPACE", "mem0")
            self.client = TinyKVClient(namespace=namespace)
        self.base_prefix = f"mem0/v1/{self.client.namespace}/".encode("utf-8")
        self._closed = False
        self._close_lock = threading.Lock()

    def _history_prefix(self, memory_id: str) -> bytes:
        return self.base_prefix + b"history/" + _digest(memory_id).encode("ascii") + b"/"

    def _messages_prefix(self, session_scope: str) -> bytes:
        return self.base_prefix + b"messages/" + _digest(session_scope).encode("ascii") + b"/"

    def add_history(
        self,
        memory_id: str,
        old_memory: Optional[str],
        new_memory: Optional[str],
        event: str,
        *,
        created_at: Optional[str] = None,
        updated_at: Optional[str] = None,
        is_deleted: int = 0,
        actor_id: Optional[str] = None,
        role: Optional[str] = None,
    ) -> None:
        record = {
            "id": str(uuid.uuid4()),
            "memory_id": memory_id,
            "old_memory": old_memory,
            "new_memory": new_memory,
            "event": event,
            "created_at": created_at,
            "updated_at": updated_at,
            "is_deleted": bool(is_deleted),
            "actor_id": actor_id,
            "role": role,
        }
        key = self._history_prefix(memory_id) + record["id"].encode("ascii")
        self.client.put(key, _json_dumps(record))

    def batch_add_history(self, records: List[Dict[str, Any]]) -> None:
        for record in records:
            self.add_history(
                record.get("memory_id"),
                record.get("old_memory"),
                record.get("new_memory"),
                record.get("event"),
                created_at=record.get("created_at"),
                updated_at=record.get("updated_at"),
                is_deleted=record.get("is_deleted", 0),
                actor_id=record.get("actor_id"),
                role=record.get("role"),
            )

    def get_history(self, memory_id: str) -> List[Dict[str, Any]]:
        prefix = self._history_prefix(memory_id)
        records = [_json_loads(value) for _, value in self.client.scan_prefix(prefix)]
        records.sort(key=lambda r: (r.get("created_at") or "", r.get("updated_at") or "", r.get("id") or ""))
        return records

    def save_messages(self, messages: List[Dict[str, Any]], session_scope: str) -> None:
        if not messages:
            return
        now = datetime.now(timezone.utc).isoformat()
        base_seq = time.time_ns()
        prefix = self._messages_prefix(session_scope)
        for index, message in enumerate(messages):
            message_id = str(uuid.uuid4())
            seq = base_seq + index
            record = {
                "id": message_id,
                "session_scope": session_scope,
                "role": message.get("role"),
                "content": message.get("content"),
                "name": message.get("name"),
                "created_at": now,
                "_seq": seq,
            }
            key = prefix + f"{seq:020d}".encode("ascii") + b"/" + message_id.encode("ascii")
            self.client.put(key, _json_dumps(record))
        # Retention is enforced by get_last_messages(limit). Not deleting old
        # rows here avoids concurrent writers evicting each other's records;
        # full history remains available for debugging/direct inspection.

    def get_last_messages(self, session_scope: str, limit: int = 10) -> List[Dict[str, Any]]:
        if limit <= 0:
            return []
        prefix = self._messages_prefix(session_scope)
        records = [_json_loads(value) for _, value in self.client.scan_prefix(prefix)]
        records.sort(key=lambda r: (r.get("_seq", 0), r.get("id", "")), reverse=True)
        selected = records[:limit]
        selected.reverse()
        return [
            {
                "role": r.get("role"),
                "content": r.get("content"),
                "name": r.get("name"),
                "created_at": r.get("created_at"),
            }
            for r in selected
        ]

    def reset(self) -> None:
        keys = [key for key, _ in self.client.scan_prefix(self.base_prefix)]
        for key in keys:
            self.client.delete(key)

    def close(self) -> None:
        with self._close_lock:
            if not self._closed:
                self.client.close()
                self._closed = True

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

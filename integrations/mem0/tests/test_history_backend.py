import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from mem0_tinykv import TinyKVHistoryManager

ADDR = os.getenv("TINYKV_ADDR", "127.0.0.1:20160")


def make_manager():
    namespace = "test-" + uuid.uuid4().hex[:12]
    manager = TinyKVHistoryManager(f"tinykv://{ADDR}/{namespace}")
    return manager


@pytest.fixture
def manager():
    m = make_manager()
    yield m
    try:
        m.reset()
    finally:
        m.close()


def test_history_roundtrip_and_reopen(manager):
    manager.add_history("m1", None, "hello", "ADD", created_at="2026-01-01T00:00:00+00:00")
    manager.add_history("m1", "hello", "hello2", "UPDATE", created_at="2026-01-02T00:00:00+00:00")
    manager.add_history("m2", None, "other", "ADD")

    history = manager.get_history("m1")
    assert [r["event"] for r in history] == ["ADD", "UPDATE"]
    assert history[0]["new_memory"] == "hello"
    assert history[1]["old_memory"] == "hello"
    assert len(manager.get_history("m2")) == 1
    assert manager.get_history("missing") == []

    reopened = TinyKVHistoryManager(f"tinykv://{ADDR}/{manager.client.namespace}")
    try:
        assert len(reopened.get_history("m1")) == 2
    finally:
        reopened.close()


def test_messages_window_and_session_isolation(manager):
    for i in range(15):
        manager.save_messages([{"role": "user", "content": f"m{i}"}], "session-A")
    manager.save_messages([{"role": "user", "content": "B0"}], "session-B")

    messages = manager.get_last_messages("session-A", limit=10)
    assert len(messages) == 10
    assert [m["content"] for m in messages] == [f"m{i}" for i in range(5, 15)]
    assert [m["content"] for m in manager.get_last_messages("session-B")] == ["B0"]
    assert manager.get_last_messages("session-A", limit=0) == []


def test_direct_tinykv_records_are_visible(manager):
    manager.add_history("direct-memory", None, "stored", "ADD")
    manager.save_messages([{"role": "assistant", "content": "direct"}], "direct-session")

    keys = []
    for key, value in manager.client.scan_prefix(manager.base_prefix):
        keys.append(key)
        assert value
    assert any(b"/history/" in k for k in keys)
    assert any(b"/messages/" in k for k in keys)


def test_concurrent_history_and_message_writes(manager):
    workers = 8
    per_worker = 20

    def write(worker):
        for i in range(per_worker):
            manager.add_history("shared", None, f"{worker}-{i}", "ADD")
            manager.save_messages(
                [{"role": "user", "content": f"{worker}-{i}"}],
                "concurrent-session",
            )

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(write, range(workers)))

    assert len(manager.get_history("shared")) == workers * per_worker
    prefix = manager._messages_prefix("concurrent-session")
    assert len(list(manager.client.scan_prefix(prefix))) == workers * per_worker
    assert len(manager.get_last_messages("concurrent-session", 10)) == 10

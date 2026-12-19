import hashlib
import json
import os

from mem0 import Memory

from mem0_tinykv import TinyKVHistoryManager, install_tinykv_backend

ADDR = os.getenv("TINYKV_ADDR", "127.0.0.1:20160")


class DeterministicEmbedder:
    def embed(self, text, memory_action=None):
        digest = hashlib.sha256(text.encode("utf-8")).digest()
        return [float(b) / 255.0 for b in digest[:8]]

    def embed_batch(self, texts, memory_action="add"):
        return [self.embed(text, memory_action) for text in texts]


class NoFactLLM:
    def generate_response(self, messages, response_format=None, tools=None, **kwargs):
        return json.dumps({"memory": []})


def test_mem0_crud_history_and_session_isolation(tmp_path):
    install_tinykv_backend()
    namespace = "mem0-flow-" + hashlib.md5(os.urandom(8)).hexdigest()
    dsn = f"tinykv://{ADDR}/{namespace}"
    config = {
        "vector_store": {
            "provider": "qdrant",
            "config": {
                "path": str(tmp_path / "qdrant"),
                "embedding_model_dims": 8,
                "collection_name": "agent_memories",
            },
        },
        "llm": {"provider": "openai", "config": {"model": "unused", "api_key": "unused"}},
        "embedder": {
            "provider": "openai",
            "config": {"model": "unused", "api_key": "unused", "embedding_dims": 8},
        },
        "history_db_path": dsn,
    }
    memory = Memory.from_config(config)
    memory.embedding_model = DeterministicEmbedder()
    memory.llm = NoFactLLM()
    assert isinstance(memory.db, TinyKVHistoryManager)

    try:
        alice = memory.add("Alice likes cats", user_id="alice", infer=False)["results"][0]
        bob = memory.add("Bob likes dogs", user_id="bob", infer=False)["results"][0]
        assert alice["id"] != bob["id"]

        alice_all = memory.get_all(filters={"user_id": "alice"})["results"]
        assert [item["id"] for item in alice_all] == [alice["id"]]
        assert memory.get_all(filters={"user_id": "bob"})["results"][0]["id"] == bob["id"]

        found = memory.search("Alice likes cats", filters={"user_id": "alice"})["results"]
        assert any(item["id"] == alice["id"] for item in found)

        memory.update(alice["id"], text="Alice likes cats and rabbits")
        events = [item["event"] for item in memory.history(alice["id"])]
        assert "ADD" in events and "UPDATE" in events

        memory.db.save_messages([{"role": "user", "content": "alice-context"}], "alice-session")
        memory.db.save_messages([{"role": "user", "content": "bob-context"}], "bob-session")
        assert memory.db.get_last_messages("alice-session")[0]["content"] == "alice-context"
        assert memory.db.get_last_messages("bob-session")[0]["content"] == "bob-context"

        memory.delete(alice["id"])
        events = [item["event"] for item in memory.history(alice["id"])]
        assert "DELETE" in events
    finally:
        memory.db.reset()
        memory.db.close()
        try:
            memory.vector_store.client.close()
        except Exception:
            pass

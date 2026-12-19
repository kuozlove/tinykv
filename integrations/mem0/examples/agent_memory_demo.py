#!/usr/bin/env python3
"""Minimal end-to-end Mem0 demo with TinyKV-backed history/messages.

Real LLM/Embedding/Qdrant settings are read from Mem0's normal config JSON.
Use --offline for a dependency-free deterministic model and local Qdrant.
"""

import argparse
import hashlib
import json
import os
import tempfile

from mem0 import Memory

from mem0_tinykv import install_tinykv_backend


class DeterministicEmbedder:
    def embed(self, text, memory_action=None):
        digest = hashlib.sha256(text.encode()).digest()
        return [float(b) / 255.0 for b in digest[:8]]

    def embed_batch(self, texts, memory_action="add"):
        return [self.embed(text, memory_action) for text in texts]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", help="Mem0 config JSON; history_db_path should be tinykv://...")
    parser.add_argument("--offline", action="store_true", help="Use deterministic models + local Qdrant")
    parser.add_argument("--user-id", default="demo-user")
    parser.add_argument("--message", default="I like cats and distributed databases.")
    args = parser.parse_args()

    install_tinykv_backend()
    if args.offline:
        qdrant_path = os.path.join(tempfile.mkdtemp(prefix="mem0-qdrant-"), "data")
        config = {
            "vector_store": {
                "provider": "qdrant",
                "config": {"path": qdrant_path, "embedding_model_dims": 8, "collection_name": "demo"},
            },
            "llm": {"provider": "openai", "config": {"model": "unused", "api_key": "unused"}},
            "embedder": {
                "provider": "openai",
                "config": {"model": "unused", "api_key": "unused", "embedding_dims": 8},
            },
            "history_db_path": "tinykv://127.0.0.1:20160/demo",
        }
    else:
        if not args.config:
            raise SystemExit("Pass --config mem0_config.example.json or use --offline")
        with open(args.config, encoding="utf-8") as f:
            config = json.load(f)

    memory = Memory.from_config(config)
    if args.offline:
        memory.embedding_model = DeterministicEmbedder()

    result = memory.add(args.message, user_id=args.user_id, infer=not args.offline)
    print("ADD", json.dumps(result, ensure_ascii=False))
    memories = memory.get_all(filters={"user_id": args.user_id})
    print("GET_ALL", json.dumps(memories, ensure_ascii=False))
    if result.get("results"):
        memory_id = result["results"][0]["id"]
        print("HISTORY", json.dumps(memory.history(memory_id), ensure_ascii=False))

    scope = f"user:{args.user_id}"
    memory.db.save_messages([{"role": "user", "content": args.message}], scope)
    print("MESSAGES", json.dumps(memory.db.get_last_messages(scope), ensure_ascii=False))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Write/check a fixed dataset across TinyKV process restarts."""

import argparse
import sys

from mem0_tinykv import TinyKVHistoryManager


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["write", "check", "cleanup"])
    parser.add_argument("--addr", default="127.0.0.1:20160")
    parser.add_argument("--namespace", required=True)
    args = parser.parse_args()

    manager = TinyKVHistoryManager(f"tinykv://{args.addr}/{args.namespace}")
    memory_id = "restart-memory"
    session = "restart-session"
    try:
        if args.action == "write":
            manager.add_history(memory_id, None, "persisted-across-restart", "ADD")
            manager.save_messages(
                [{"role": "user", "content": "message-before-restart"}],
                session,
            )
            print("WRITE_OK", args.namespace)
        elif args.action == "check":
            history = manager.get_history(memory_id)
            messages = manager.get_last_messages(session)
            assert len(history) == 1, history
            assert history[0]["new_memory"] == "persisted-across-restart"
            assert messages[0]["content"] == "message-before-restart"
            print("RESTART_RECOVERY_OK", args.namespace)
        else:
            manager.reset()
            print("CLEANUP_OK", args.namespace)
    finally:
        manager.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"PERSISTENCE_PROBE_FAILED: {exc}", file=sys.stderr)
        raise

#!/usr/bin/env python3
"""Inspect Mem0 history/message records stored directly in TinyKV."""

import argparse

from mem0_tinykv import TinyKVHistoryManager


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--addr", default="127.0.0.1:20160")
    parser.add_argument("--namespace", default="mem0")
    parser.add_argument("--samples", type=int, default=3)
    args = parser.parse_args()

    manager = TinyKVHistoryManager(f"tinykv://{args.addr}/{args.namespace}")
    try:
        history = messages = 0
        samples = []
        for key, value in manager.client.scan_prefix(manager.base_prefix):
            if b"/history/" in key:
                history += 1
            elif b"/messages/" in key:
                messages += 1
            if len(samples) < args.samples:
                samples.append((key.decode("utf-8", "replace"), value.decode("utf-8", "replace")))
        print(f"namespace={args.namespace} history_records={history} message_records={messages}")
        for key, value in samples:
            print(f"KEY {key}\nVAL {value}")
    finally:
        manager.close()


if __name__ == "__main__":
    main()

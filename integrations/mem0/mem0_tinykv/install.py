from __future__ import annotations


def install_tinykv_backend() -> None:
    """Patch Mem0's imported SQLiteManager factory in place.

    Mem0 2.x constructs SQLiteManager from mem0.memory.main. Patching the
    module attribute covers Memory, AsyncMemory, and the other helper classes
    without maintaining a fork of Mem0.
    """
    import mem0.memory.main as memory_main
    import mem0.memory.storage as storage

    from .history import TinyKVHistoryManager

    storage.SQLiteManager = TinyKVHistoryManager
    memory_main.SQLiteManager = TinyKVHistoryManager

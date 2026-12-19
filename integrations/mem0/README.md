# Mem0 × TinyKV Agent Memory Backend

该集成把 Mem0 的 **history records** 和 **recent messages** 从本地 SQLite 迁移到 TinyKV RawKV。Agent、LLM、Embedding、Qdrant 检索和 Mem0 的 Memory CRUD 流程均不需要改写。

## 架构

```text
Agent / TinySQL-like application
          │
          ▼
Mem0 Memory.add / search / update / delete / history
          │
          ├── LLM + Embedding + Qdrant（保持原配置）
          │
          └── mem0.memory.main.SQLiteManager
                    │  install_tinykv_backend() 替换
                    ▼
              TinyKVHistoryManager
                    │  JSON records + prefix scans
                    ▼
              TinyKV RawGet / RawPut / RawDelete / RawScan
                    │
                    ▼
              TinyKV Raft Storage + Badger
```

## 目录

- `mem0_tinykv/client.py`：RawKV gRPC 客户端。
- `mem0_tinykv/history.py`：与 `SQLiteManager` 同接口的历史/消息后端。
- `mem0_tinykv/install.py`：无侵入替换 Mem0 的 SQLiteManager。
- `proto/rawkv.proto`：与官方字段编号兼容的精简 RawKV 协议。
- `tests/`：真实 TinyKV 集成测试与 Mem0 端到端测试。
- `scripts/persistence_probe.py`：跨 TinyKV 重启的数据恢复验证。
- `scripts/inspect_keys.py`：直接扫描 TinyKV，检查记录确实落库。

## 启动 TinyKV

在 TinyKV 仓库根目录：

```bash
make kv scheduler

# 终端 1
./bin/tinyscheduler-server

# 终端 2（数据目录可自行指定）
mkdir -p /tmp/tinykv-agent-data
./bin/tinykv-server \
  -scheduler=127.0.0.1:2379 \
  -addr=127.0.0.1:20160 \
  -path=/tmp/tinykv-agent-data
```

新初始化的单 Region 通常是 `region_id=2`、`peer_id=3`、`store_id=1`，客户端默认使用这些值。如果你的集群不同，通过环境变量覆盖：

```bash
export TINYKV_REGION_ID=2
export TINYKV_PEER_ID=3
export TINYKV_STORE_ID=1
export TINYKV_REGION_VERSION=1
export TINYKV_REGION_CONF_VERSION=1
```

当前客户端面向单 Region 部署；如果数据量导致 Region split，需要扩展 scheduler/PD 路由（本附加题的数据规模不会触发）。

## 安装

```bash
cd integrations/mem0
python3 -m venv .venv
.venv/bin/pip install -e '.[mem0,test]'
```

如果使用本机 Mem0 源码而不是 PyPI：

```bash
.venv/bin/pip install -e /path/to/mem0
.venv/bin/pip install -e '.[test]'
```

## 接入现有 Mem0

只需在创建 `Memory` 前调用一次安装函数：

```python
from mem0 import Memory
from mem0_tinykv import install_tinykv_backend

install_tinykv_backend()

config = {
    # 原来的 qdrant / llm / embedder 配置保持不变
    "vector_store": {"provider": "qdrant", "config": {...}},
    "llm": {"provider": "openai", "config": {...}},
    "embedder": {"provider": "openai", "config": {...}},
    "history_db_path": "tinykv://127.0.0.1:20160/agent-memory",
}
memory = Memory.from_config(config)
```

也可以使用 `examples/mem0_config.example.json`，填入现有 LLM、Embedding 和 Qdrant 配置后运行：

```bash
export MEM0_TELEMETRY=False
python examples/agent_memory_demo.py --config examples/mem0_config.example.json
```

无外部模型时可运行确定性离线演示（仍使用真实 Qdrant 本地存储）：

```bash
python examples/agent_memory_demo.py --offline
```

## 数据模型与隔离

所有 key 都有命名空间前缀：

```text
mem0/v1/{namespace}/history/{sha256(memory_id)}/{history_uuid}
mem0/v1/{namespace}/messages/{sha256(session_scope)}/{seq}/{message_uuid}
```

- 不同 `namespace`（可对应环境/应用）互不影响。
- history 按 `memory_id` 精确隔离。
- message window 按 `session_scope` 隔离；对 scope 做 SHA-256，避免相邻用户/会话前缀互相扫描。
- Mem0 向量数据仍通过原有 metadata filters（如 `user_id`）隔离。

消息读取时按写入序号取最近 `limit` 条并按时间正序返回。旧消息不会在并发写入时被物理删除，避免多个 writer 同时执行“删除窗口外记录”而误删新消息；需要审计时仍可直接扫描全部消息记录。

## 测试

先启动 TinyKV，然后：

```bash
export MEM0_TELEMETRY=False
pytest -q tests/test_history_backend.py tests/test_mem0_flow.py
```

重启恢复：

```bash
python scripts/persistence_probe.py write --namespace restart-demo
# 终止 tinykv-server，再用同一个 -path 重启
python scripts/persistence_probe.py check --namespace restart-demo
```

直接检查底层记录：

```bash
python scripts/inspect_keys.py --namespace agent-memory
```

实测结果见 [VALIDATION.md](VALIDATION.md)。

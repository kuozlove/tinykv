# 附加题验证记录

验证日期：2026-12-19。

## 环境

- macOS，TinyKV 单 Store + TinyScheduler，Raft 模式。
- TinyKV gRPC：`127.0.0.1:20160`；Scheduler：`127.0.0.1:2379`。
- Mem0 2.2.1 源码 + Python 3.13。
- Qdrant：Mem0 原生 Qdrant vector store；端到端测试使用本地持久化 path。
- LLM/Embedding：端到端流程使用确定性本地 fake，避免依赖外部 API；真实 OpenAI-compatible LLM/Embedding 的配置入口保持不变，未使用真实外部服务做本次验证。

## 1. TinyKV RawKV 连通性

```text
RAWKV_PUT_GET_OK
```

## 2. History / Message / 隔离 / 并发

```text
4 passed in 0.12s
```

覆盖：

- history 新增、查询、重新打开 manager 后读取；
- 15 条消息只返回最近 10 条，session A/B 互不可见；
- 直接扫描 TinyKV 能看到 history/messages 原始 key/value；
- 8 线程 × 20 次并发写入，共 160 条 history 和 160 条 message，无丢失；最近窗口仍只返回 10 条。

## 3. 真实 Mem0 Memory 流程

```text
1 passed in 0.70s
```

覆盖：

- `Memory.add(..., infer=False)` 新增 Alice/Bob 记忆；
- `get_all(filters={"user_id": ...})` 用户隔离；
- `search(..., filters=...)` 向量检索；
- `update()` 后 history 出现 `UPDATE`；
- `delete()` 后 history 出现 `DELETE`；
- `memory.db` 实际类型为 `TinyKVHistoryManager`；
- 不同 session 的消息窗口隔离。

离线 demo 也实际输出了 ADD/GET_ALL/HISTORY/MESSAGES。

## 4. 进程终止与重启恢复

写入固定数据后：

```text
WRITE_OK restart-demo-20261219
KILL_PID=42637
TINYKV_STOPPED
```

对 TinyKV 进程执行 `kill -9`，使用同一数据目录重启后：

```text
RESTART_RECOVERY_OK restart-demo-20261219
```

说明已响应的 RawPut 数据在 Raft/Badger 中持久化，重启后 history 与 message 均可恢复。

## 5. 与任务书要求对应

| 要求 | 状态 |
|---|---|
| 跑通 Mem0 Agent Memory | 已完成 add/search/get_all/update/delete/history demo |
| 增加 TinyKV Backend | `TinyKVHistoryManager` + RawKV client |
| 替换历史/消息 SQLite | `install_tinykv_backend()` 替换 Mem0 的 SQLiteManager |
| Memory 增删改查与历史查询 | 已验证 |
| 不同用户/会话隔离 | memory_id + session_scope 前缀，另有 namespace |
| 重启恢复 | kill -9 后同目录重启验证通过 |
| 直接读取 TinyKV | `inspect_keys.py` 和 prefix-scan 测试 |
| 并发写入 | 8 线程 × 20 次验证，无记录丢失 |

## 待真实环境补充的验证

如果课程要求必须使用线上 LLM、Embedding 和独立 Qdrant 服务，只需在 `examples/mem0_config.example.json` 填入现有服务地址和密钥后重跑 demo；本次代码没有改变这些上层组件的调用方式。

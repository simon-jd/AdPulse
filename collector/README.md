`uvicorn adpulse.collector:app --host 0.0.0.0 --port 8088`。

POST `/v1/events`，请求含 `client_batch_id` 和 `events`（1–1000 条）。单请求最多 2 MiB。
Kafka 同一事务提交 raw 记录和完整接收清单之后才返回 202；失败返回 503。
客户端重试可能形成新的接收批次，业务 ID 保持相同，下游依据业务键去重。
坏业务 schema 仍持久接收，由清洗作业隔离并保留接收证据。

### 接入模式

`COLLECTOR_MODE` 默认是 `A0`，请求等待同一把事务锁。设为 `A` 后，每个进程只有一个事务槽。
请求体通过校验后尝试占槽。槽忙时立即返回 503 和 `Retry-After: 1`，不排队。
调用方取消等待后，已开始的 Kafka 事务仍持有槽位，直至后台调用结束。
响应丢失时提交结果可能未知，重试要保留原业务 ID。

A 模式下，检测到 producer 被隔离（fencing）或其他致命错误后，`/health` 返回 503，
后续有效请求也返回 503，不再尝试事务。确认同一 `COLLECTOR_TRANSACTIONAL_ID` 的其他实例已退出后，
可重启 collector，或在进程内调用 `SingleSlotWriter.replace()` 显式更换已停用的 producer。
不要用同一事务 ID 同时启动多个工作进程。参见[准入与故障验证](../docs/evidence/concurrent-ingest/admission.md)。

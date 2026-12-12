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

### 并发与合并提交

模式由进程启动时的环境变量选择，HTTP 请求与成功响应格式保持不变。

| COLLECTOR_MODE | 配置与默认值 | 准入与提交 |
| --- | --- | --- |
| B | `COLLECTOR_PRODUCERS=2`，可选 2、4、8 | 空闲 producer 各处理一个请求。全忙时立即拒绝。 |
| C | `COLLECTOR_LINGER_MS=5` | 从最早入队的请求开始计时，到期或达到合并上限就提交。 |
| D | `COLLECTOR_WAIT_MS=100` | 空闲时立即提交，忙时把新请求留给下一批。预计排队超过预算就拒绝。 |

B 的事务 ID 在 `COLLECTOR_TRANSACTIONAL_ID` 后追加 `-0`、`-1` 等序号。
被隔离的 producer 退出轮转。还有健康成员时继续服务，全被隔离时 `/health` 返回 503。

C 和 D 共用一个提交线程，按入队顺序处理。默认等待队列长 `COLLECTOR_QUEUE=64`，
不含正在提交的一组。每个事务至多合并 `COLLECTOR_GROUP=16` 个请求，不能超过队列上限。
各请求有独立的 `batch_id`、入队时的 `received_at` 和清单。写完全部 raw 后统一 flush，
同一事务写入各份清单，提交成功后才分别响应。事务失败则整组返回 503。
HTTP 取消不撤销已入队的请求。关闭时停止接入并排空队列。检测到隔离后停止提交，
待处理请求返回 503。B、C、D 通过显式重启恢复停用的 producer。

D 用最近的提交耗时估算等待。初值为 10 ms，每次取旧值的 7/8 加上本次耗时的 1/8。
排在前面的每个满组算一次，正在执行的一组取估计耗时与已耗时的较大者。
预算只用于接入决策，无法保证实际响应时间。拒绝准入时返回 503 和 `Retry-After: 1`。
客户端超时重试时保留原事件 ID。相同 `client_batch_id` 可能对应多份清单。
参见[故障验证方法](../docs/evidence/concurrent-ingest/fault-protocol.md)。

[并发接入的负载表、故障验收与容量判定规则](../docs/evidence/concurrent-ingest/protocol.md)

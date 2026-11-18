# 制品版本对冲查询网关

只读查询两个本地目录副本的制品版本。主副本优先，150 ms 内没有拿到**完整、有效**的成功答复才补查备副本；主端提前失败（5xx、连接错误、残包）则立即补查。先完成的成功答复生效；一端报错时继续等未结束的一端。整次查询 600 ms 硬上限，两端都失败或超时返回错误，绝不返回"伪成功"。

## 启动

```bash
docker compose up --build
```

| 地址 | 说明 |
| --- | --- |
| http://localhost:8000/docs | 网关交互界面：改副本状态、查制品、看采用的副本与版本 |
| http://localhost:8000/v1/replicas | 两个副本的实时状态与计数 |
| http://localhost:8001/docs | 主副本控制台 |
| http://localhost:8002/docs | 备副本控制台 |

端口可通过 `GATEWAY_PORT` / `PRIMARY_PORT` / `BACKUP_PORT` 覆盖。

## 在 /docs 里试

1. `GET /v1/replicas` — 两个副本都是 healthy。
2. `POST /v1/replicas/primary/control`，body `{"delay_ms": 400}`。
3. `GET /v1/artifacts/checkout-api` — 约 150 ms 后返回，响应头
   `X-Served-By: backup`、`X-Hedged: true`，body 里 `served_by` / `version`
   就是实际采用的副本和版本。
4. `POST /v1/replicas/primary/control/reset` 复原。
5. `POST /v1/replicas/primary/control` `{"status": "fail"}` + 查询 — 主端立刻
   503，备端在约 5 ms 内被调用并胜出。
6. 两个副本都 `{"status": "fail"}` — 网关返回 **502** `application/problem+json`，
   `attempts` 里能看到两端各自的失败原因。
7. 两个副本都 `{"delay_ms": 2000}` — 网关在 600 ms 内返回 **504**，不会拿半截数据当成功。

副本控制字段（`POST /v1/replicas/{primary|backup}/control`）：

| 字段 | 作用 |
| --- | --- |
| `delay_ms` | 答复前的人为延迟 |
| `status` | `ok` / `fail`（`fail` 时所有制品请求返回 503） |
| `fail_first` | 接下来 N 次请求返回 503，之后自愈 |
| `garble` | 200 但 JSON 被截断（模拟损坏副本） |
| `stall_body_ms` | 先发半截 body，停顿后再发剩下的（模拟卡住） |

## 语义实现

查询流程见 `gateway/engine.py`：

- **首发主副本**，150 ms（`HEDGE_DELAY_MS`）计时器到期仍未拿到完整成功才发备端。
- `_attempt` 只把 **200 + 可解析 JSON + artifact/version/digest 校验通过** 记为 `ok`；503、连接错误、截断 JSON、字段不符都算失败，会立刻触发补查。
- 失败不会提前结束查询：主端失败后备端已在跑，就继续等它；备端失败后主端还在跑，就继续等主端。
- 一旦出现成功答复，另一端立即取消，**迟到答复不会改写结果**（`_cancel` 后不再读取其 `payload`）。
- 同一轮里多个答复同时到达时，按各自的 `finished_at` 取真正最早的。
- 600 ms（`TOTAL_BUDGET_MS`）为硬上限，内部留 15 ms 序列化余量，保证客户端看到的耗时不超过上限。到期/双方失败一律走 `application/problem+json` 错误路径。

### 并发与名额回收

`gateway/limiter.py` 是带优先级的票据式限流器：

- 最多 4 个（`MAX_UPSTREAM_INFLIGHT`）在途上游请求。
- 主请求优先级 0，补发请求优先级 10；队列按 `(priority, 入队序号)` 出队，**补发不会挤掉已在等待的首发请求**（`test_hedges_queue_behind_waiting_primaries` 直接验证顺序）。
- 名额用唯一 ticket 标识，释放时校验该 ticket 是否仍是当前持有者，因此重复释放、迟到释放都不会误伤后续请求（`test_release_is_idempotent_and_ticket_checked`）。
- 客户端断开时 `_watch_disconnect` 取消查询任务，`_attempt` 的 `finally` 归名额；排队中被取消也会把自己从队列里摘掉。实测断开后 `active`/`waiting` 在数十毫秒内归零，副本侧同时观测到 `in_flight` 回落（副本用 `request.is_disconnected()` 提前放弃延迟等待）。
- 控制面（`/v1/replicas/...`）使用独立连接池，不占用这 4 个查询名额。

查询结果的可观测信息：

| 位置 | 内容 |
| --- | --- |
| 响应头 `X-Served-By` | `primary` / `backup` |
| 响应头 `X-Hedged`、`X-Elapsed-Ms`、`X-Hedge-Launched-Ms` | 是否补发、耗时、补发时刻 |
| body `served_by` / `version` / `hedged` / `elapsed_ms` | 同上，`/docs` 里直接可见 |
| body `attempts[]`（错误时） | 每次尝试的结果、耗时、状态码、失败原因 |
| `GET /v1/limiter` | `active`、`waiting`、`max_active`、累计准入/释放数 |

## 目录副本

`data/primary`、`data/backup` 是真实的目录树，形如 `<artifact>/<version>.json`，容器只读挂载。两份副本故意不完全一致：备份缺少 `checkout-api@2.13.6` 与 `ledger-worker@2.0.0`，所以查询 `ledger-worker` 时主备返回的最新版本不同，可以直接验证"采用哪一份的版本"。

## 测试

```bash
pip install -r requirements-dev.txt
python3 -m pytest
```

26 个用例覆盖：正常主胜、150 ms 补发、提前失败立即补发、残包/卡 body 视为失败、单端失败仍等另一端、双端失败 502、超时 504、404 语义、限流上限、优先级顺序、ticket 式释放、客户端断开回收、控制面隔离、`/docs` 与 OpenAPI 可用。

没有 Docker 时也可以本地跑同一套进程：

```bash
./scripts/dev.sh start   # 8001 主副本、8002 备副本、8000 网关
./scripts/dev.sh stop
```

## 配置

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `HEDGE_DELAY_MS` | 150 | 补发阈值 |
| `TOTAL_BUDGET_MS` | 600 | 整次查询上限 |
| `MAX_UPSTREAM_INFLIGHT` | 4 | 上游在途请求上限 |
| `PRIMARY_URL` / `BACKUP_URL` | compose 内服务名 | 副本地址 |

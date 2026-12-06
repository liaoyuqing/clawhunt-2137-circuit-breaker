# gw_circuit · 厂商模型三态熔断器（Redis + Lua，多进程共享）

按 `(provider, model)` 维度熔断：`closed → open → half-open → closed`。状态全部落在 Redis hash
`gw:cb:{provider}:{model}` 里，**每一次判定和转换都在单个 Lua 脚本内完成**，因此多个 worker 进程
共享同一份权威状态，不会出现「两个进程同时放行探测」「边读边改导致计数丢失」这类竞态。

- 纯 Python 客户端封装 + 5 个 Lua 脚本，兼容 Redis 3.0（Lua 5.1，只用确定性命令；客户端强制 RESP2，
  避免 redis-py 8 默认发送 `HELLO` 被旧服务器拒绝）。
- FastAPI 演示服务：`POST /api/gw/circuits/{provider}/{model}/call`（走熔断判断）与
  `GET /api/gw/circuits/{provider}/{model}`（查快照）。
- 依赖其他工单的部分全部是 `Protocol` 接口桩：厂商客户端、备用切换路由、事件总线、调用日志。

## 1. 快速开始（本机实测：Windows / Python 3.11.9 / Redis 3.0.504）

```bash
python -m venv .venv
.venv\Scripts\activate            # Windows；Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

启动演示服务（需要一个可用的 Redis；`REDIS_URL` 未设置时连默认实例 `redis://<host>:6379/0`）：

```bash
# 环境变量只从进程环境读取，不落盘、不进代码
export REDIS_URL=redis://<host>:6379/0
export PYTHONPATH=src
python -m uvicorn gw_circuit.demo.app:app --host <host> --port 8099
```

另一个终端里跑冒烟脚本（脚本在 `scripts/demo_smoke.py`，逐条打印真实 HTTP 结果）：

```bash
DEMO_URL=http://<host>:8099 python scripts/demo_smoke.py
```

本机实跑输出（2026-12-06，原样粘贴）：

```text
GET /healthz                 HTTP 200
  redis reachable: True
POST program (5 x 500)       HTTP 200
POST call #1 (500)           HTTP 200
  allowed=True state=closed fail_count=1 opened=False
POST call #2 (500)           HTTP 200
  allowed=True state=closed fail_count=2 opened=False
POST call #3 (500)           HTTP 200
  allowed=True state=closed fail_count=3 opened=False
POST call #4 (500)           HTTP 200
  allowed=True state=closed fail_count=4 opened=False
POST call #5 (500)           HTTP 200
  allowed=True state=open fail_count=0 opened=True
POST call #6 (blocked)       HTTP 200
  allowed=False error_code=CIRCUIT_OPEN fallback_used=True vendor_calls=5
GET circuit snapshot         HTTP 200
  state=open open_duration_ms=30000 retry_after_ms=29987
  events=['gw.circuit.opened']
POST reset                   HTTP 200
POST call #1 (400)           HTTP 200
POST call #2 (400)           HTTP 200
POST call #3 (400)           HTTP 200
POST call #4 (400)           HTTP 200
POST call #5 (400)           HTTP 200
  state=closed fail_count=0 (400 must not count)
```

`retry_after_ms` 随读取时刻变化，上面是当次实跑的数值；其余字段稳定。

可以看到第 6 次请求在 open 期间没有发往厂商（`vendor_calls` 仍为 5，厂商桩只被调用 5 次），
直接走备用路由并记 `error_code=CIRCUIT_OPEN`；连续 5 次 400 一次都没有计入失败。

## 2. 状态机（含全部阈值与计时）

```mermaid
stateDiagram-v2
    [*] --> closed
    closed --> closed: 成功 / 忽略类结果（record_success）
    closed --> open: 窗口内失败数 >= 5 且 失败率 >= 50%（60s 滚动窗口）
    open --> open: acquire 拒绝，reason=open，返回 retry_after_ms（不发厂商）
    open --> half_open: now - opened_at >= open_duration（默认 30s，Lua 内 CAS 只转一次）
    half_open --> half_open: 放行探测（最多 2 个，Lua 内 CAS 占位）
    half_open --> half_open: 第 3 个及以后拒绝，reason=half_open_probe_limit
    half_open --> closed: 2 个探测全部成功（mask 去重），duration 重置为 30s
    half_open --> open: 任一探测失败，duration = min(2 * duration, 300s)
    half_open --> open: 探测超时守护（默认 120s，下一次 acquire 惰性触发）
```

```text
                    fails>=5 且 rate>=50% (窗口 60s)
      +-------------------------------------------------+
      |                                                 v
  +--------+  2 个探测都成功, duration:=30s         +------+
  | closed | <-------------------------------------  | open |
  +--------+                                        +------+
      ^                                                 |
      | 成功/忽略                    now-opened_at >= duration (30s 起, 翻倍封顶 300s)
      |                                                 v
      |                                          +-----------+
      +----------------------------------------- | half_open |
              2 个探测都成功                       +-----------+
                                                      |  任一失败
                                                      v
                                                 open, duration x2 (30→60→120→240→300 封顶)
```

计时只用一个时钟源：Redis 服务器的 `TIME`（毫秒）。调用方也可以显式传 `now_ms`，测试用它做
确定性的「时间旅行」，生产代码不传，天然多进程一致。

### 阈值参数表

| 参数 | 环境变量 | 默认值 | 说明 |
| --- | --- | ---: | --- |
| `window_ms` | `GW_CB_WINDOW_MS` | 60000 | 滚动窗口长度（ms），左开右闭 |
| `min_failures` | `GW_CB_MIN_FAILURES` | 5 | 窗口内最少失败数 |
| `failure_rate_permille` | `GW_CB_FAILURE_RATE_PERMILLE` | 500 | 失败率下限，千分比；500 = 50% |
| `base_open_ms` | `GW_CB_BASE_OPEN_MS` | 30000 | open 初始持续时长；恢复后也重置为它 |
| `max_open_ms` | `GW_CB_MAX_OPEN_MS` | 300000 | 翻倍封顶（5 分钟） |
| `max_probes` | `GW_CB_MAX_PROBES` | 2 | half-open 放行的探测数 |
| `probe_timeout_ms` | `GW_CB_PROBE_TIMEOUT_MS` | 120000 | half-open 探测超时守护；0 关闭 |
| `key_prefix` | `GW_CB_KEY_PREFIX` | `gw:cb:` | 状态键前缀（测试按命名空间隔离） |
| `events_key` | `GW_CB_EVENTS_KEY` | `gw:cb:events` | 共享事件流水 list |

`open_duration` 的翻倍序列固定为 **30s → 60s → 120s → 240s → 300s（封顶）**；
只要回到 `closed`，立刻重置回 30s。

## 3. Redis 数据结构

| 键 | 类型 | 内容 |
| --- | --- | --- |
| `gw:cb:{provider}:{model}` | hash | `state`、`generation`、`opened_at`、`open_duration_ms`、`half_open_admitted`、`half_open_success`、`half_open_mask`、`half_open_started_at`、`consecutive_open_failures`、`last_transition_at`、`seq` |
| `gw:cb:{provider}:{model}:win:req` | zset | 每次被放行的请求，score = 毫秒时间戳（滚动窗口） |
| `gw:cb:{provider}:{model}:win:fail` | zset | 计入失败的请求，score = 毫秒时间戳 |
| `gw:cb:events` | list | 状态转换流水（Lua 原子写入，`LTRIM` 保留最近 1000 条） |

- `half_open_mask` 是位掩码：第 k 个探测成功时置第 k 位，重复上报不会重复计数（幂等）。
- `generation` 每次状态转换 +1，并编进 ticket（`c:{gen}:{seq}` / `h:{gen}:{idx}`）：迟到的结果带着
  旧 generation 上报时返回 `stale`，不会污染新状态。
- 窗口清理与统计都用 `ZREMRANGEBYSCORE` / `ZCOUNT`（`now-window+1 .. now`），不靠进程内计数器。

## 4. Lua 脚本（原子转换）

| 脚本 | 谁调用 | 一次原子完成的事 |
| --- | --- | --- |
| `lua/acquire.lua` | `CircuitBreaker.acquire` / `allow` | 初始化 hash；open 到期转 half-open（CAS）；half-open 探测超时守护；占探测位；closed 登记请求；拒绝时给出 `retry_after_ms` |
| `lua/record_failure.lua` | `CircuitBreaker.record_failure` | 校验 ticket generation；closed 计数并判断「失败≥5 且 50%」触发 open；half-open 任一失败立即重新 open 并翻倍时长 |
| `lua/record_success.lua` | `CircuitBreaker.record_success` | half-open 位掩码去重；两个探测都成功才切 closed 并重置时长；closed 状态只回执 |
| `lua/snapshot.lua` | `CircuitBreaker.snapshot` | 只读快照 + 滚动窗口计数/失败率，不产生副作用 |
| `lua/reset.lua` | `CircuitBreaker.reset` | 删除某 (provider, model) 的全部键（运维/测试） |

所有脚本的时间都从 `ARGV` 传入（客户端读 Redis `TIME`），脚本内不调用 `TIME`/`RANDOMKEY` 这类
非确定性命令，因此 Redis 3.0 也能在脚本里安全执行，且多个 worker 共享同一时钟。

## 5. 失败分类（`src/gw_circuit/classify.py`）

| 上游结果 | 是否计入失败 | error_code |
| --- | --- | --- |
| 超时（connect / read / 408） | 计入 | `UPSTREAM_TIMEOUT` |
| 连接错误（reset / DNS / TLS） | 计入 | `UPSTREAM_CONNECTION` |
| 5xx | 计入 | `UPSTREAM_5XX` |
| 裸 429（没有配额标记） | 计入 | `UPSTREAM_RATE_LIMIT` |
| 400 / 401 / 403 | 不计入 | `CLIENT_ERROR` |
| 其他 4xx | 不计入 | `CLIENT_ERROR` |
| 内容安全拦截（`content_blocked` 等 flag，任意状态码） | 不计入 | `CONTENT_BLOCKED` |
| 配额拒绝（`quota_exceeded` 等 flag，任意状态码） | 不计入 | `QUOTA_EXCEEDED` |
| 2xx / 3xx | 不计入（成功） | — |

判定顺序：传输错误 → 内容安全 flag → 配额 flag → 400/401/403 → 408 → 5xx → 429 → 其他 4xx。
flag 优先于状态码，所以「HTTP 429 + `quota_exceeded`」会被正确归为配额拒绝而不是限流失败。

裸 429（没有配额标记）默认计入失败：它是上游过载信号，不是调用方错误；需求里「不计入」的是
**配额拒绝**，靠 `quota_exceeded` 一类 flag 精确识别，二者不会混淆。如需把裸 429 也视为忽略，
改 `classify.py` 里 `status == 429` 分支即可，不影响其他规则。

## 6. 对接点（依赖其他工单的接口，全部先用接口桩）

所有契约都在 `src/gw_circuit/` 里以 `Protocol` 定义，桩实现可直接替换：

| 契约 | 文件 | 方法签名 | 生产侧替换 |
| --- | --- | --- | --- |
| `VendorClient` | `gateway.py` | `invoke(provider, model, request: dict) -> VendorResponse(status_code, body, flags)` | 真实 OpenAI 兼容厂商客户端；超时抛 `VendorTimeout`，网络错误抛 `VendorConnectionError` |
| `FallbackRouter` | `fallback.py` | `route(*, provider, model, reason, request) -> FallbackResult` | 备用模型切换 / 降级路由 |
| `EventBus` | `events.py` | `publish(topic, payload)`、`events(topic=None)` | Kafka / NATS / Redis Streams 适配器 |
| `CallLogSink` | `calllog.py` | `write(CallLogEntry)` | SQLAlchemy 调用日志表 / 日志管道 |

事件契约：状态变化时发布 `gw.circuit.opened` / `gw.circuit.closed`（另发一条诊断用的
`gw.circuit.half_open`），payload 含 `provider`、`model`、`from_state`、`to_state`、
`open_duration_ms`、`generation`、`at_ms`。兜底可见性由 Redis list `gw:cb:events` 提供：
进程内总线桩即使没接 broker，事件也不会丢。

调用日志：open/half-open 期间被拒绝的请求写 `outcome=circuit_open`、`error_code=CIRCUIT_OPEN`、
`fallback_used=True`、`retry_after_ms`；正常放行的请求写真实 outcome（`success` / `failure` /
`ignored`）与分类后的 `error_code`。

## 7. 目录结构

```text
gateway/
├── README.md
├── requirements.txt
├── pytest.ini                 # pythonpath=src, testpaths=tests
├── scripts/
│   └── demo_smoke.py          # 对运行中的演示服务做端到端 HTTP 冒烟
├── src/gw_circuit/
│   ├── __init__.py            # 公开 API
│   ├── config.py              # CircuitConfig + 环境变量读取
│   ├── breaker.py             # CircuitBreaker（acquire/allow/record_success/record_failure/snapshot/reset/events）
│   ├── classify.py            # 失败分类（超时/5xx/连接 vs 400/401/403/内容/配额）
│   ├── gateway.py             # ModelGateway：熔断判断 -> 厂商调用 -> 分类 -> 记录 -> 备用路由
│   ├── fallback.py            # FallbackRouter 契约 + StaticFallbackRouter 桩
│   ├── events.py              # EventBus 契约 + 内存桩 + NullEventBus
│   ├── calllog.py             # CallLogSink 契约 + 内存桩
│   ├── lua/
│   │   ├── acquire.lua        # 放行/拒绝 + open->half_open + 探测占位
│   │   ├── record_failure.lua # 计数、触发 open、half-open 失败翻倍
│   │   ├── record_success.lua # 探测成功去重、half-open->closed
│   │   ├── snapshot.lua       # 只读快照
│   │   └── reset.lua          # 清理单个熔断器
│   └── demo/
│       ├── app.py             # FastAPI 演示（call / snapshot / program / events / reset）
│       └── vendor_stub.py     # 可编程厂商桩：ok/500/timeout/connection/400/401/403/429/content_block/quota
└── tests/
    ├── conftest.py            # 私有 Redis、命名空间、假时钟
    ├── test_classify.py       # 分类表驱动（21 例）
    ├── test_window_trip.py    # 60s 滚动窗口与开断边界（8 例）
    ├── test_half_open.py      # half-open 探测、恢复、翻倍、封顶（8 例）
    ├── test_gateway_fallback.py # open 不发厂商 + 事件 + 调用日志（6 例）
    ├── test_api.py            # FastAPI 端到端（5 例）
    ├── test_multiprocess.py   # 多进程共享（4 例）
    └── workers/worker.py      # 多进程测试用的独立 worker 进程
```

## 8. 运行测试

测试不依赖本机 6379 上的共享 Redis：`tests/conftest.py` 会优先用 `redis-server` 可执行文件在
**空闲端口起一个私有实例**（会话级，跑完销毁），避免同机其他任务 `FLUSHDB` 干扰；
设置 `TEST_REDIS_URL` 可以直接指向已有实例。

```bash
python -m pytest
```

本机实跑输出：

```text
52 passed, 1 warning in 31.39s
```

分文件（同样是本机实跑）：

```text
python -m pytest tests/test_classify.py          -> 21 passed in 2.72s
python -m pytest tests/test_window_trip.py       ->  8 passed in 4.68s
python -m pytest tests/test_half_open.py         ->  8 passed in 5.00s
python -m pytest tests/test_gateway_fallback.py  ->  6 passed in 4.79s
python -m pytest tests/test_api.py               ->  5 passed, 1 warning in 9.44s
python -m pytest tests/test_multiprocess.py      ->  4 passed in 45.13s
```

覆盖点：

- **滚动窗口与开断**：恰好 5 次失败且 50% 时开断；失败率 49% 不开断；成功数把失败率压到 50% 以下
  不开断；60s 边界内的失败计入、`>60s` 的旧失败被清理后不再计入（用显式 `now_ms` 精确到毫秒）；
  open 后第 6 次请求不再发往厂商。
- **half-open**：open 到期后只放行 2 个探测，第 3 个 `half_open_probe_limit`；2 个探测都成功才回
  closed 并把时长重置 30s；任一失败立即重新 open，时长 30→60→120→240→300 封顶；过期探测（旧
  generation）上报返回 `stale`；探测超时守护会翻倍。
- **分类**：超时/5xx/连接计入；400/401/403/内容安全/配额不计入（含「429 + 配额 flag」）；
  表格化参数化覆盖 21 个组合。
- **网关**：open 期间 `vendor.invoke` 调用次数不增加，请求交给 `FallbackRouter`；调用日志出现
  `CIRCUIT_OPEN`；`gw.circuit.opened` / `gw.circuit.closed` 事件可断言。
- **HTTP**：5 次 500 后开断、第 6 次返回 `CIRCUIT_OPEN` + fallback；快照含 `call_log` 与 `event_bus`；
  非法 stub outcome 返回 422。
- **多进程**：`tests/workers/worker.py` 是独立 `python` 进程（自己的解释器、自己的 CircuitBreaker），
  只通过 Redis 通信，验证 4 件事：① 写进程开断后读进程看到同一 `generation/opened_at`；
  ② 4 个进程同时抢 half-open 探测，只有 2 个被放行且 ticket 不重复；③ 一个探测失败后另一个
  进程看到时长翻倍；④ 4 个进程各 120 次并发调用，状态永远合法、`half_open_admitted <= 2`、
  事件流水里 open 时长只出现在 20/40/80/160/200（测试用的加速参数）以内。

## 9. 验收对照

| 需求 | 实现位置 | 用例 | 实测 |
| --- | --- | --- | --- |
| 状态存 `gw:cb:{provider}:{model}`，多 worker 共享 | `breaker.key()`、`lua/*.lua` | `test_two_processes_read_the_same_state` | 通过：两进程读到的 `generation`/`opened_at` 一致 |
| 状态转换全部 Lua 原子 | `lua/acquire|record_failure|record_success` | 全部状态机用例 | 通过：无「边读边改」窗口 |
| closed：60s 内失败≥5 且失败率≥50% → open | `record_failure.lua` | `test_window_trip.py` | 通过：49% 不转、恰好 5 次 50% 转、60s 边界精确 |
| open 持续 30s → half-open | `acquire.lua` | `test_half_open.py` | 通过：29999ms 仍拒绝、30000ms 转探测 |
| half-open 只放行 2 个探测（并发不超发） | `acquire.lua` CAS | `test_half_open.py`、`test_multiprocess.py` | 通过：第 3 个拒绝；4 进程抢只有 2 个 ticket |
| 探测全成功 → closed 并重置时长 | `record_success.lua` | `test_half_open.py` | 通过：duration 回到 30000 |
| 任一探测失败 → open 且时长翻倍（30→300 封顶） | `record_failure.lua` | `test_half_open.py`、`test_multiprocess.py` | 通过：30→60→120→240→300，超 300 保持 300 |
| 失败分类（超时/5xx/连接计；400/401/403/内容/配额不计） | `classify.py` | `test_classify.py` | 通过：21 个组合全绿 |
| open 期间不发厂商，交备用切换 | `gateway.py`、`fallback.py` | `test_gateway_fallback.py` | 通过：`vendor_calls` 不增、fallback 收到 `reason=open` |
| 事件 `gw.circuit.opened` / `gw.circuit.closed` | `lua/*.lua` + `events.py` | `test_gateway_fallback.py`、`test_api.py` | 通过：内存总线与 Redis 流水都能看到 |
| 调用日志 `error_code=CIRCUIT_OPEN` | `gateway.py`、`calllog.py` | `test_gateway_fallback.py`、`test_api.py` | 通过 |
| 演示 POST/GET 接口 | `demo/app.py` | `test_api.py`、`scripts/demo_smoke.py` | 通过：真实 HTTP 输出见第 1 节 |

## 10. 边界与已知取舍

1. **探测超时不是后台定时器**：half-open 期间的探测超时守护在下一次 `acquire` 时惰性触发（默认
   120s）。没有常驻调度进程，符合「无状态 worker + Redis 共享」的部署方式；代价是熔断器不会在
   无人调用时自己推进状态，但无人调用时状态本来也不影响任何请求。
2. **事件双写**：转换事件由 Lua 原子写入 Redis list，再由 Python 客户端发布到 `EventBus`。两处
   内容一致但没有跨系统事务；接 broker 时以 Redis list 为准做补偿投递。
3. **时钟**：默认取 Redis `TIME`，所有 worker 共用；若 Redis 本身重同步时间，窗口统计会随之平移。
4. **RESP2**：客户端强制 `protocol=2`，因为 Redis 3.0 不认识 `HELLO`；升级到 Redis 6+ 后可以改回默认。
5. **共享时间线**：`(provider, model)` 是熔断粒度，同一厂商不同模型互不影响；如需「厂商级」熔断，
   再包一层同样的 `CircuitBreaker` 即可，键自然不同。


# 芯片 CI 许可席位预约服务

任务说明：芯片 CI 提交构建作业时，指定跑综合、时序分析或两项都跑；用两个本地许可服务各管一个席位；作业拿齐所需席位才启动样例构建进程，进程退出后归还；申请被拒或回执超时本次不开工并收回本次借出的所有席位；一路慢应答时另一路有空席的作业照常开工；值班员可查作业状态和席位实际占用；Docker Compose 启动并附调用示例。

本仓库是一个可直接运行的实现，包含：

| 组件 | 目录 | 端口 | 说明 |
| --- | --- | --- | --- |
| 许可服务（综合） | `license_service/` | 9101 | 单席位租约（lease）+ 故障注入 |
| 许可服务（时序） | `license_service/` | 9102 | 同上，服务 ID/特性为 `timing` |
| 预约服务 | `booking_service/` | 9200 | 作业编排、进程管理、归还与对账 |
| 样例构建 | `booking_service/sample_build.py` | — | 拿齐席位后由预约服务拉起独立进程 |
| 集成测试 | `tests/` | 随机端口 | 真实子进程 + 真实 HTTP |

## 快速启动（Docker Compose）

```bash
docker compose up --build
```

启动后：

- 预约服务 API 文档：<http://localhost:9200/docs>
- 综合许可服务：<http://localhost:9101/docs>
- 时序许可服务：<http://localhost:9102/docs>

一键演示（需要宿主机有 `curl`，可选 `jq`）：

```bash
./examples/demo.sh
```

不使用 Docker 的本地运行方式：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
./examples/run_local.sh            # 另开终端执行 ./examples/demo.sh
```

## 调用示例

### 提交作业（只跑综合 / 只跑时序 / 两项都跑）

```bash
# 两项都跑
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"night-shift-42","features":["synthesis","timing"]}'

# 只跑综合
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' -d '{"features":["synthesis"]}'

# 只跑时序
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' -d '{"features":["timing"]}'
```

返回 `202` 和作业快照（`job_id`、`status` 等）。作业异步执行：`queued → acquiring → building → cleaning → succeeded|failed`。

### 值班员查询

```bash
# 看全部作业 / 按状态过滤
curl -sS http://localhost:9200/jobs
curl -sS 'http://localhost:9200/jobs?status=building'

# 看单个作业：失败原因、每次借还记录、构建退出码与日志
curl -sS http://localhost:9200/jobs/<job_id>

# 看席位实际占用（预约服务实时汇总两个许可服务）
curl -sS http://localhost:9200/seats

# 健康与连通性
curl -sS http://localhost:9200/healthz
curl -sS http://localhost:9200/services
```

`/seats` 返回每个许可服务的 `capacity / occupied / available / seats.holder_id / fault`。`/jobs/{id}` 的 `cleanup` 字段记录本次借还结果：`released_tokens`、`recovered`、`remaining_after_recover`、`verify_attempts`、`verified_absent`。

### 故障注入（模拟慢应答 / 借出后丢回执）

```bash
# 综合许可服务慢应答 3 秒（席位先落账，再延迟回包）
curl -sS -X POST http://localhost:9101/admin/fault \
  -H 'Content-Type: application/json' -d '{"slow_response_ms":3000}'

# 时序许可服务借出后丢回执 8 秒（响应改为 504 receipt_lost）
curl -sS -X POST http://localhost:9102/admin/fault \
  -H 'Content-Type: application/json' -d '{"drop_receipt_ms":8000}'

# 复位
curl -sS -X POST http://localhost:9101/admin/fault -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0,"drop_receipt_ms":0}'
```

`GET /admin/fault` 查看当前故障设置；`POST /admin/release_all` 仅用于演示/应急清空席位。

## 行为约定（与需求逐条对应）

1. **按需取席**：作业声明 `synthesis` / `timing` / 两者；预约服务按固定全局顺序（综合→时序）逐个取席，只接触作业需要的许可服务。
2. **拿齐才开工**：所有所需席位都拿到后才 `create_subprocess_exec` 启动样例构建；许可证全程持有到进程退出。
3. **退出即归还**：构建进程退出立即 `release` 每个 token，随后按 `holder_id` 做 `recover` 兜底，并用 `/leases?holder_id=` 核对清零，最多重试 3 次。
4. **被拒不开工**：任一许可服务返回 `409 seat_unavailable` → 作业 `failed`（`failure.reason=seat_unavailable`），不启动构建，回滚已借席位。
5. **回执超时不开工**：请求超时或收到 `504 receipt_lost` → `failure.reason=receipt_timeout`，不启动构建。由于超时可能发生在许可服务落账之前，清理前会先短暂等待（`CLEANUP_SETTLE_SECONDS`），再 release 已知 token、按 holder 恢复、核对清零并重试，覆盖“回执丢了但席位已借出”的窗口。
6. **慢应答不阻塞另一路**：每个作业独立协程、无全局排队锁；卡在慢综合的作业只占自己的时间，同时段只跑时序的作业照常取席、开工、完工。
7. **查询**：`/jobs`、`/jobs/{id}`、`/seats` 面向值班员；`/jobs/{id}` 含事件时间线与清理对账。

### 为什么不会互相死锁

- 每次取席单独发 HTTP 请求，等待期间不持有任何进程内锁（状态锁只用于内存字典的短临界区）。
- 取席顺序固定为配置顺序（Compose 中 `synthesis` 在 `timing` 前），任一时刻不会出现“A 占综合等时序、B 占时序等综合”的环路。
- 失败作业先归还已拿到的席位再退出，不会留下半持状态。

## 关键配置

预约服务环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `LICENSE_SERVICES` | `{"synthesis":"http://127.0.0.1:9101","timing":"http://127.0.0.1:9102"}` | 特性名→许可服务地址，JSON；键顺序即取席顺序 |
| `LICENSE_TIMEOUT_SECONDS` | `5` | 单次取席请求超时（回执超时阈值） |
| `CLEANUP_TIMEOUT_SECONDS` | `5` | 归还/恢复请求超时 |
| `CLEANUP_SETTLE_SECONDS` | `0.4` | 回执超时后、首次恢复前的等待窗口 |
| `CLEANUP_VERIFY_ATTEMPTS` | `3` | 归还后核对“该 holder 席位为 0”的尝试次数 |
| `CLEANUP_RETRY_DELAY_SECONDS` | `0.2` | 核对失败后重试间隔 |
| `BUILD_SECONDS` | `3`（Compose） | 样例构建时长 |
| `SAMPLE_BUILD_EXIT_CODE` | `0` | 样例构建退出码（测试模拟失败构建） |
| `MAX_BUILD_LOG_CHARS` | `20000` | 作业里保留的构建日志上限 |

许可服务环境变量：`LICENSE_SERVICE_ID`、`LICENSE_FEATURE`、`LICENSE_CAPACITY`（默认 1）、`LICENSE_SLOW_RESPONSE_MS`、`LICENSE_DROP_RECEIPT_MS`。

## 接口一览

许可服务（每个席位一个实例）：

- `GET /healthz`、`GET /seats`、`GET /leases[?holder_id=]`
- `POST /leases`（拿席，`409` 已占）、`POST /leases/{token}/release`、`POST /recover`（按 holder 幂等回收）
- `GET|POST /admin/fault`、`POST /admin/release_all`

预约服务：

- `POST /jobs`（`202`）、`GET /jobs[?status=][&limit=]`、`GET /jobs/{id}`
- `GET /seats`（实时汇总）、`GET /services`、`GET /healthz`

失败原因取值：`seat_unavailable`（被拒）、`receipt_timeout`（回执超时/丢失）、`license_unavailable`（连不上）、`license_error`（其他异常响应）、`build_failed`（样本构建非 0 退出）、`seat_reclaim_incomplete`（归还核对失败）、`internal_error`。

## 测试

```bash
.venv/bin/python -m pytest tests -q
```

18 个集成用例，均为真实 uvicorn 子进程 + 随机端口。覆盖：两席/单席作业、构建期间占席、并发双特性作业串行不互相卡死、单特性作业并行、慢综合不阻塞纯时序作业、慢应答超时回滚双席、丢回执后按 holder 回收、迟到的丢回执响应不复活席位、第二个服务被拒时回滚第一个席位、构建失败仍归还、未知特性拒绝、值班查询、单服务宕机隔离、服务中途停机时停构建并归还席位。

## 已知限制

- 单进程内存态：预约服务重启会丢失作业历史；许可服务重启会丢失租约（生产应换持久化/外部协调）。
- 租约无 TTL/心跳续租：进程被强杀（如容器 OOM）时席位会残留到下一次 `recover`；未做后台巡检回收。
- 没有租约过期扫描；预约服务崩溃后不会自动清理其在途席位。
- 无鉴权、无 TLS，仅面向内网/演示。
- 构建进程是仓库内的样例脚本，不是真实 EDA 工具；真实接入需替换 `sample_build.py` 的启动命令。
- 并发策略是“抢不到就失败”而非排队重试；如需排队可加租约等待队列。

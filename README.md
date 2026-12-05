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

SIGTERM 停机 / 只重启预约服务的专项演示（两种作业并存：一个仍在跑的长构建 + 一个回执丢失、正在核对席位的作业；输出停机前后经现有 API 看到的席位变化）：

```bash
docker compose up --build -d      # 首次或代码更新后先构建
./examples/demo_restart.sh         # 内部执行 docker compose restart booking
```

不使用 Docker 的本地运行方式：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
./examples/run_local.sh            # 另开终端执行 ./examples/demo.sh
```

> 沙箱/CI 中没有 Docker 时，同一套停机流程由 `tests/test_shutdown_restart.py`
> 用真实 uvicorn 子进程 + 真实 SIGTERM + 同端口重启覆盖（见“测试”一节）。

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

# 可选 build_seconds：覆盖样例构建时长（0.05–3600 秒），主要用于停机/重启演示与测试；
# 不传时使用环境变量 BUILD_SECONDS。
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"long-build","features":["synthesis"],"build_seconds":20}'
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

# 归还路径慢应答 2.5 秒（release/recover/GET /leases 每个请求先延迟再处理，
# 用于制造“一个作业仍在核对席位、另一个已停下的构建先归还”的停机交错）
curl -sS -X POST http://localhost:9102/admin/fault \
  -H 'Content-Type: application/json' \
  -d '{"cleanup_delay_ms":2500}'

# 复位
curl -sS -X POST http://localhost:9101/admin/fault -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0,"drop_receipt_ms":0,"cleanup_delay_ms":0}'
```

`GET /admin/fault` 查看当前故障设置；`POST /admin/release_all` 仅用于演示/应急清空席位。
许可服务也可用环境变量 `LICENSE_SLOW_RESPONSE_MS`、`LICENSE_DROP_RECEIPT_MS`、
`LICENSE_CLEANUP_DELAY_MS` 在启动时预置故障。

## 行为约定（与需求逐条对应）

1. **按需取席**：作业声明 `synthesis` / `timing` / 两者；预约服务按固定全局顺序（综合→时序）逐个取席，只接触作业需要的许可服务。
2. **拿齐才开工**：所有所需席位都拿到后才 `create_subprocess_exec` 启动样例构建；许可证全程持有到进程退出。
3. **退出即归还**：构建进程退出立即 `release` 每个 token，随后按 `holder_id` 做 `recover` 兜底，并用 `/leases?holder_id=` 核对清零，最多重试 3 次。
4. **被拒不开工**：任一许可服务返回 `409 seat_unavailable` → 作业 `failed`（`failure.reason=seat_unavailable`），不启动构建，回滚已借席位。
5. **回执超时不开工**：请求超时或收到 `504 receipt_lost` → `failure.reason=receipt_timeout`，不启动构建。由于超时可能发生在许可服务落账之前，清理前会先短暂等待（`CLEANUP_SETTLE_SECONDS`），再 release 已知 token、按 holder 恢复、核对清零并重试，覆盖“回执丢了但席位已借出”的窗口。
6. **慢应答不阻塞另一路**：每个作业独立协程、无全局排队锁；卡在慢综合的作业只占自己的时间，同时段只跑时序的作业照常取席、开工、完工。
7. **查询**：`/jobs`、`/jobs/{id}`、`/seats` 面向值班员；`/jobs/{id}` 含事件时间线与清理对账。
8. **SIGTERM 停机必须把在途归还做完**：uvicorn 收到 SIGTERM 后进入 lifespan 停机，预约服务取消全部作业协程，但归还清扫以**独立的受保护任务**运行——取消落在 settle/release/recover/verify 任何一步都不会中断归还；每个作业先停掉自己的样例构建进程组并**确认进程退出**（SIGTERM 宽限后升级 SIGKILL 并再次等待），随后才 release token、按 holder 做 recover、用 `/leases?holder_id=` 核对清零。各作业的清扫并发执行、互不等待：一个作业在慢许可服务上核对时，另一个已停下的构建可以先归还。lifespan 会等待所有作业任务与清扫任务结束（预算 `SHUTDOWN_DRAIN_SECONDS`），并在日志输出最终席位审计；Compose 中 booking 的 `stop_grace_period: 45s` 大于该预算，避免 Docker 提前 SIGKILL。两路许可服务保持可用时，仅 `docker compose restart booking` 后旧作业的席位全部收回，新预约进程（内存作业历史为空）上的新作业可直接拿席。

### 为什么不会互相死锁

- 每次取席单独发 HTTP 请求，等待期间不持有任何进程内锁（状态锁只用于内存字典的短临界区）。
- 取席顺序固定为配置顺序（Compose 中 `synthesis` 在 `timing` 前），任一时刻不会出现“A 占综合等时序、B 占时序等综合”的环路。
- 失败作业先归还已拿到的席位再退出，不会留下半持状态。

## SIGTERM 停机与“只重启预约服务”演练

只重启预约服务（`docker compose restart booking`）时，两个许可服务容器不重启、租约仍在其内存中。旧版本的停机流程直接 `task.cancel()` 所有作业并 `gather` 等待：若 SIGTERM 恰好落在某个作业**归还阶段**（尤其是回执丢失后的 `CLEANUP_SETTLE_SECONDS` 等待或核对重试），`CancelledError` 会从 `_cleanup_attempt` 直接逸出，本次归还中途夭折——按 holder 的 recover 可能根本没发出，席位就一直挂在旧作业名下，下一次构建 `409 seat_unavailable`。该竞态只在特定时序出现，所以表现为“有时卡住”。

修复后的停机协议（`booking_service/app.py` 的 `_shutdown_drain` / `_drain_cleanup_sweep` / `_terminate_build_process`）：

1. uvicorn 收到 SIGTERM → 关闭监听与连接排空 → 执行 lifespan 停机；
2. 置停机标记，取消全部作业任务以打断取席等待与构建 `wait`；
3. 构建作业在取消处理中对自己的进程组发 SIGTERM，`proc.wait()` **确认退出**（宽限 `BUILD_STOP_GRACE_SECONDS`，超时 SIGKILL 并再等 `BUILD_KILL_CONFIRM_SECONDS`），然后才进入归还；
4. 每个作业的归还清扫（release 已知 token → 按 holder recover 全部触碰过的服务 → 最多 `CLEANUP_VERIFY_ATTEMPTS` 轮核对、失败补 recover）作为独立 `asyncio.Task` 运行，作业协程用 `asyncio.shield` 等待它；作业任务被取消时清扫任务不受影响，helper 会继续等到清扫结果；
5. 所有作业清扫并发进行；lifespan 再显式等待全部清扫任务（总预算 `SHUTDOWN_DRAIN_SECONDS`，默认 30s），并有进程安全网与最终 `/seats` 审计日志；
6. 进程退出后（uvicorn 会在 lifespan 完成后按惯例重新抛出捕获的 SIGTERM，容器退出码常为 143/-15，属正常），新 booking 进程启动时做一次只读席位审计并记录残留 holder。

专项演示脚本 `examples/demo_restart.sh` 会制造两种作业并存：

- 作业 A：`synthesis` + `build_seconds=20` 的长构建，SIGTERM 时仍在跑；
- 作业 B：`timing` + `drop_receipt_ms=8000`（借席回执丢失，席位已落账）+ `cleanup_delay_ms=2500`（归还/核对慢），SIGTERM 时正处于 cleaning 阶段。

脚本在重启期间直接轮询两个许可服务的 `/seats`（booking 的 HTTP 监听此时正在关闭），可看到采样序列中 **A 的综合席位先归零，而 B 的时序席位仍挂在 B 名下，数个采样后才归零**；重启后经 `GET /booking/seats` 与 `GET /leases?holder_id=` 确认 A、B 均无残留，再提交双特性作业 C 成功。本地无 Docker 时可用 `BOOKING_RESTART_CMD=...` 把重启动作替换为本地进程的 SIGTERM+重启（集成测试即采用等价的真实子进程方式）。

实测记录见交付说明（本仓库根目录之外的任务汇报）与 `tests/test_shutdown_restart.py`。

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
| `BUILD_SECONDS` | `3`（Compose） | 样例构建时长；请求体 `build_seconds` 可逐作业覆盖 |
| `SAMPLE_BUILD_EXIT_CODE` | `0` | 样例构建退出码（测试模拟失败构建） |
| `MAX_BUILD_LOG_CHARS` | `20000` | 作业里保留的构建日志上限 |
| `SHUTDOWN_DRAIN_SECONDS` | `30` | SIGTERM 后等待作业任务与归还清扫完成的总预算；Compose `stop_grace_period`（45s）须大于它 |
| `BUILD_STOP_GRACE_SECONDS` | `5` | 停机时给样例构建进程组 SIGTERM 后等待退出的秒数，超时升级 SIGKILL |
| `BUILD_KILL_CONFIRM_SECONDS` | `2` | SIGKILL 后再次等待并确认进程回收的秒数 |

许可服务环境变量：`LICENSE_SERVICE_ID`、`LICENSE_FEATURE`、`LICENSE_CAPACITY`（默认 1）、`LICENSE_SLOW_RESPONSE_MS`、`LICENSE_DROP_RECEIPT_MS`、`LICENSE_CLEANUP_DELAY_MS`（归还/审计路径延迟，故障注入用）。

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

21 个集成用例，均为真实 uvicorn 子进程 + 随机端口。覆盖：两席/单席作业、构建期间占席、并发双特性作业串行不互相卡死、单特性作业并行、慢综合不阻塞纯时序作业、慢应答超时回滚双席、丢回执后按 holder 回收、迟到的丢回执响应不复活席位、第二个服务被拒时回滚第一个席位、构建失败仍归还、未知特性拒绝、值班查询、单服务宕机隔离、服务中途停机时停构建并归还席位；`tests/test_shutdown_restart.py` 另覆盖：`build_seconds` 覆盖、**SIGTERM 落在归还阶段（长 settle 窗口）时丢回执作业仍被 holder 回收且同端口重启后新作业成功**、**两种作业并存时已停下的构建先于慢核对作业归还（顺序检查点 + 慢归还故障）**。

> 本仓库开发/验证环境无 Docker 守护进程时，上述测试与 `examples/demo_restart.sh`
> 的本地等价跑法使用同一套真实进程与 HTTP 代码路径；Compose 仅负责编排与端口映射。

## 已知限制

- 单进程内存态：预约服务重启会丢失作业历史（新进程的 `/jobs` 为空）；许可服务重启会丢失租约（生产应换持久化/外部协调）。本次修复保证的是**预约服务收到 SIGTERM 正常停机**时在退出前排空在途归还；`docker compose restart booking` 走的正是这条路径。
- 租约无 TTL/心跳续租：进程被强杀（如 `SIGKILL`、容器 OOM、主机断电）时席位会残留到下一次 `recover`；未做后台巡检回收。预约进程启动时只做只读席位审计并在日志中告警残留 holder，不会自动回收未知 holder 的席位（避免误收其他实例的租约）。
- 没有租约过期扫描；预约服务被 `SIGKILL` 或崩溃后不会自动清理其在途席位，需要值班员用 `POST /recover {"holder_id":"<旧作业ID>"}` 或演示用 `POST /admin/release_all` 处理。
- SIGTERM 排空受 `SHUTDOWN_DRAIN_SECONDS` 预算与 Compose `stop_grace_period` 约束；若许可服务长时间不可达导致 HTTP 超时累积超过宽限，Docker 仍可能 SIGKILL 预约进程。需求场景（两路许可服务保持可用）下清扫为秒级完成。
- 无鉴权、无 TLS，仅面向内网/演示。
- 构建进程是仓库内的样例脚本，不是真实 EDA 工具；真实接入需替换 `sample_build.py` 的启动命令。停机时按进程组 SIGTERM→等待→SIGKILL 确认的流程对真实构建同样适用，但真实工具若忽略 SIGTERM 且运行超过 `BUILD_STOP_GRACE_SECONDS` 会被 SIGKILL。
- 并发策略是“抢不到就失败”而非排队重试；如需排队可加租约等待队列。

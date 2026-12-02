# 包裹轨迹查询 · FastAPI 灰度网关

一个用于新版包裹轨迹服务灰度发布的网关示例：值班员在网页上开启试跑，可向新版样例服务
注入延迟或报错，发起并发查件，观察切流状态和每一笔答复的实际版本。

## 架构

```
值班员浏览器 (http://localhost:8000/)
        │
        ▼
┌────────────────────┐    首选/回落     ┌──────────────────────┐
│  gateway (FastAPI) │ ───────────────▶ │ v1 旧版轨迹服务 :8001 │
│  灰度状态机 + 代理  │ ───────────────▶ │ v2 新版轨迹服务 :8002 │
└────────────────────┘                  └──────────────────────┘
```

- `gateway/`：灰度网关。统一查件入口 `/track`，试跑控制 `/api/trial/*`，
  故障注入代理 `/api/simulate*`、`/api/v1/simulate*`，状态查询 `/api/status`。
- `gateway/scheduler.py`：旧版回源调度（在途/排队上限、回落优先、直走防饿死、排队到期 503）。
- `services/v1`：旧版样例服务，固定成功；支持延迟注入以便演练回源变慢。
- `services/v2`：新版样例服务，支持 `normal / error / slow / flaky` 四种模拟模式。
- `web/index.html`：值班员控制台（原生 HTML/JS，无构建步骤）。
- `tests/scheduler_test.py`：调度器单元测试。
- `tests/e2e_test.py`：三服务真实 HTTP 端到端自测。

## 灰度规则（实现于 `gateway/state.py`）

1. 每轮试跑最多把 **20 笔**查询交给新版（`TRIAL_QUOTA`）。试跑期间进来的第 21 笔及以后
   **直接走旧版，不必等待**试跑结束。
2. 新版成功 → 用新版答复；新版报错或网关侧超时（默认 2s，`GATEWAY_V2_TIMEOUT`）
   → **回落旧版答复，该笔仍计一次失败**。
3. 累计 **2 次失败立即停止分流**（`FAILURE_LIMIT`），后续查询全部走旧版。
4. **收齐 20 笔试跑结果且失败不足 2 次** → 自动全量切换到新版。
5. 停止（含自动停止和手动撤回）后可马上重开新一轮；每轮有独立 `round_id`，
   **旧轮迟到的结果只记日志、不计入新轮**。

## 旧版回源调度（实现于 `gateway/scheduler.py`）

`/track` 的旧版回源分两类：**回落**（新版失败后回旧版）与**直走**（未试跑、已停止、
配额超额等直接走旧版）。两类共享同一套容量，避免回落挤掉直走、或直走挤占回落：

| 规则 | 默认值 | 环境变量 |
| --- | --- | --- |
| 两类合计在途上限 | 4 | `V1_MAX_INFLIGHT` |
| 两类合计排队上限 | 8 | `V1_QUEUE_MAX` |
| 为回落预留的在途名额 | 2（直走在途最多 2） | `V1_FALLBACK_RESERVE` |
| 排队等待上限 | 1s | `V1_QUEUE_WAIT_TIMEOUT` |
| 有直走在等时连续放行回落的笔数 | 3 | `V1_FALLBACK_BURST` |

- 有空额时**回落优先**；同类请求按入队顺序（FIFO）放行。
- 有直走请求在排队时，连续放行 3 笔回落后，**下一名额给等得最久的直走请求**。
- **队列满立即 503**；排队满 1s 仍未放行也 503，结束这笔查件。
  503 答复体带 `reason`（`queue_full` / `queue_wait_timeout`）与 `queue_wait_ms`。
- 试跑请求因**回落**排队收到 503 时，**仍登记一次新版失败**，记录归属**开查时的轮次**；
  若轮次已切换/停止，则按旧轮迟到结果忽略，不计入新轮。
- 直走排队被 503 只结束该笔查件，不计入试跑失败计数。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网关/控制台   http://localhost:8000/
# v1 直连      http://localhost:8001/
# v2 直连      http://localhost:8002/
```

停止：`docker compose down`。

## 不用 Docker 的本地启动方式

```bash
pip install -r requirements.txt
PYTHONPATH=. uvicorn services.v1.app:app --port 8001
PYTHONPATH=. uvicorn services.v2.app:app --port 8002
V1_BASE=http://127.0.0.1:8001 V2_BASE=http://127.0.0.1:8002 \
PYTHONPATH=. uvicorn gateway.app:app --port 8000
```

## 控制台操作流程

1. 打开 http://localhost:8000/ ，点击「开启试跑（新轮）」。
2. 在「新版故障注入」中选择模式并应用：
   - `error`：新版直接回 500，演练报错回落；
   - `slow`（延迟填 3s，大于网关 2s 超时）：演练超时回落；
   - `flaky`：按概率报错，演练累计失败自动停止。
3. 在「旧版回源延迟」中把 v1 调慢（如 1.5s），配合上面的 `error`/`slow`，
   即可复现「新版失败回落 + 直走」同时争抢旧版容量的场景。
4. 在「并发查件」中设置笔数（如 20 / 21 / 50），点击并发查询，
   批次结果会逐笔显示答复版本、排队类别（直走/回落）、排队耗时，以及 503 的原因
   （`queue_full` / `queue_wait_timeout`）。
5. 页面每 2 秒刷新切流状态（轮次、已派/已收、成功/失败计数）、旧版调度面板
   （在途/排队/503 计数）与逐笔查询表、事件流。
6. 「停止 / 撤回」可随时把流量切回全量旧版，之后可立即开启下一轮。

## 主要 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/track?tracking_no=...` | 统一查件，响应含 `target` / `answered_by` / `fallback` / `round_id` / `queue_kind` / `queue_wait_ms`；旧版排队被拒时返回 503 |
| GET | `/api/status` | 灰度状态、当前轮计数、最近 50 笔查询、事件流、旧版调度快照（`v1_scheduler`） |
| POST | `/api/trial/start` | 开启新一轮试跑 |
| POST | `/api/trial/stop` | 停止试跑 / 从全量新版撤回 |
| GET/POST | `/api/simulate` | 查看/设置 v2 故障注入（代理到 v2 的 `/control/simulate`） |
| POST | `/api/simulate/reset` | v2 恢复正常 |
| GET/POST | `/api/v1/simulate` | 查看/设置 v1 延迟注入（代理到 v1 的 `/control/simulate`） |
| POST | `/api/v1/simulate/reset` | v1 恢复正常 |
| GET | `/docs` | 网关 OpenAPI 文档 |

## 自测

```bash
python tests/scheduler_test.py   # 旧版调度器单元测试（在途/排队上限、预留、优先与让步、503 到期）
python tests/e2e_test.py         # 三服务真实 HTTP 端到端自测
```

e2e 脚本会自动在 18000/18001/18002 端口拉起三个 uvicorn 进程，并覆盖：
空闲全旧版、20 笔成功全量切换、手动撤回、立即重开、报错 2 次自动停止、
超时回落计失败、21 笔并发超额直走旧版、旧轮迟到结果隔离、
13 笔回落并发（4 在途 / 8 排队 1s 到期 503 / 1 笔队满立即 503）、停止态 12 笔直走并发
（2 在途 / 8 排队 / 2 队满立即 503）、跨轮 503 归属开查轮次。

## 设计说明与限制

- 灰度状态与旧版调度都保存在网关进程内存中，使用 `asyncio.Lock` 保证并发下计数原子；
  因此 Compose 中网关只适合单副本运行，多副本需替换为 Redis 等共享存储。
- 网关对 v2 的调用超时为 2s；超时/5xx/连接错误都会回落 v1 并计失败。
  回落时若旧版排队被拒（队满或满 1s），客户端拿到 503，这笔查件结束。
- 在途请求如果跨越了“停止 + 重开”，其返回会按携带的旧 `round_id` 识别为迟到结果，
  在查询表中标记 `stale_round_ignored`（含 503 结果），不影响新轮计数。
- 直走请求在一次轮次内若遇到旧版排队 503，当前实现直接结束该笔、不做重试；
  如需“503 后重新入队”，需另行设计重试预算。
- 本次验证环境没有安装 Docker（`docker` 命令与 `/var/run/docker.sock` 均不存在，
  当前用户也无创建用户命名空间/安装包的权限），因此 Docker Compose 未实机启动；
  改为用相同代码在本机以 uvicorn 起三服务完成实测。`docker-compose.yml` 已补充
  调度相关环境变量，可用 `docker compose up --build` 复核。

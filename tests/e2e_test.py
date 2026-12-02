"""端到端自测：灰度网关 + v1 + v2 三服务真实 HTTP 联调。

用法：
  python tests/e2e_test.py
脚本会在本机自动拉起三个 uvicorn 进程（默认 18000/18001/18002 端口），
全部断言通过后退出码为 0。

覆盖场景：
  1. 未开启试跑：全部走旧版
  2. 试跑 20 笔成功 -> 自动全量切换新版
  3. 停止/撤回 -> 立即回到全量旧版
  4. 重开新一轮 -> round_id 递增
  5. v2 报错 2 次 -> 立即停止分流，失败笔回落旧版且 HTTP 200
  6. v2 超时（slow）-> 回落旧版并计失败
  7. 超额查询（21 笔并发）-> 仅 20 笔派新版，第 21 笔直接旧版，无需等待
  8. 旧轮迟到结果不计入新轮
  9. 旧版回源调度：直走/回落两类合计 4 笔在途、8 笔排队；回落排队满 1s 或队满 -> 503，
     503 笔按开查时的轮次登记一次新版失败
"""
from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT_V1 = int(os.getenv("E2E_PORT_V1", "18001"))
PORT_V2 = int(os.getenv("E2E_PORT_V2", "18002"))
PORT_GW = int(os.getenv("E2E_PORT_GW", "18000"))

V1_URL = f"http://127.0.0.1:{PORT_V1}"
V2_URL = f"http://127.0.0.1:{PORT_V2}"
GW_URL = f"http://127.0.0.1:{PORT_GW}"

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((PASS if cond else FAIL, name, detail))
    print(f"  [{PASS if cond else FAIL}] {name} {detail}")
    if not cond:
        raise AssertionError(name + " " + detail)


def wait_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"port {port} not ready in {timeout}s")


async def wait_health(client: httpx.AsyncClient, url: str) -> None:
    for _ in range(50):
        try:
            r = await client.get(url + "/health")
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.3)
    raise RuntimeError(f"{url} health check failed")


def spawn(module: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=ROOT)
    log = open(f"/tmp/e2e_{port}.log", "ab")
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port)],        cwd=ROOT, env=env,
        stdout=log, stderr=subprocess.STDOUT,
    )


async def track(client: httpx.AsyncClient, tn: str) -> dict:
    r = await client.get(GW_URL + "/track", params={"tracking_no": tn})
    assert r.status_code == 200, r.text
    return r.json()


async def status(client: httpx.AsyncClient) -> dict:
    return (await client.get(GW_URL + "/api/status")).json()


async def set_sim(client: httpx.AsyncClient, **kw) -> None:
    r = await client.post(V2_URL + "/control/simulate", json=kw)
    r.raise_for_status()


async def reset_sim(client: httpx.AsyncClient) -> None:
    await client.post(V2_URL + "/control/reset")


async def set_v1_sim(client: httpx.AsyncClient, **kw) -> None:
    r = await client.post(V1_URL + "/control/simulate", json=kw)
    r.raise_for_status()


async def reset_v1_sim(client: httpx.AsyncClient) -> None:
    await client.post(V1_URL + "/control/reset")


async def track_raw(client: httpx.AsyncClient, tn: str) -> tuple[int, dict]:
    """查件但不假设 200：返回 (status_code, body)，供 503 场景使用。"""
    r = await client.get(GW_URL + "/track", params={"tracking_no": tn})
    try:
        body = r.json()
    except ValueError:
        body = {"raw": r.text}
    return r.status_code, body


async def main() -> int:
    procs = [
        spawn("services.v1.app:app", PORT_V1),
        spawn("services.v2.app:app", PORT_V2),
    ]
    env = dict(os.environ, PYTHONPATH=ROOT,
               V1_BASE=V1_URL, V2_BASE=V2_URL, GATEWAY_V2_TIMEOUT="2.0",
               V1_MAX_INFLIGHT="4", V1_QUEUE_MAX="8", V1_QUEUE_WAIT_TIMEOUT="1.0",
               V1_FALLBACK_RESERVE="2", V1_FALLBACK_BURST="3")
    gw_log = open(f"/tmp/e2e_{PORT_GW}.log", "ab")
    procs.append(subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "gateway.app:app",
         "--host", "127.0.0.1", "--port", str(PORT_GW)],
        cwd=ROOT, env=env, stdout=gw_log, stderr=subprocess.STDOUT,
    ))
    try:
        for p in (PORT_V1, PORT_V2, PORT_GW):
            wait_port(p)
        async with httpx.AsyncClient(timeout=15.0) as client:
            await wait_health(client, V1_URL)
            await wait_health(client, V2_URL)
            await wait_health(client, GW_URL)
            print("== 三服务已就绪 ==")

            # ---- 场景 1：未开启试跑，全部走旧版 ----
            print("[场景1] 空闲态查询全部走旧版")
            r = await track(client, "IDLE-1")
            check("空闲态 answered_by=v1", r["answered_by"] == "v1", str(r["answered_by"]))
            check("空闲态 target=v1", r["target"] == "v1")
            check("空闲态无 fallback", r["fallback"] is False)

            # ---- 场景 2：20 笔成功 -> 全量切换 ----
            print("[场景2] 试跑 20 笔成功后全量切换新版")
            await reset_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid1 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"PASS-{rid1}-{i}") for i in range(20)
            ])
            check("20 笔全部由 v2 答复",
                  all(x["answered_by"] == "v2" for x in batch))
            check("20 笔均无回落", all(x["fallback"] is False for x in batch))
            snap = await status(client)
            check("状态切换为 switched", snap["mode"] == "switched", snap["mode"])
            check("收齐 20 笔", snap["round"]["collected"] == 20)
            check("失败 0 次", snap["round"]["failures"] == 0)
            check("结束原因 trial_passed",
                  snap["round"]["end_reason"] == "trial_passed")
            r = await track(client, "AFTER-SWITCH-1")
            check("全量切换后新查询走 v2", r["answered_by"] == "v2")
            check("全量切换后 round_id 一致", r["round_id"] == rid1)

            # ---- 场景 3：撤回 -> 全量旧版 ----
            print("[场景3] 手动撤回新版")
            s = (await client.post(GW_URL + "/api/trial/stop")).json()
            check("撤回后状态 stopped", s["mode"] == "stopped", s["mode"])
            r = await track(client, "AFTER-STOP-1")
            check("撤回后查询回到 v1", r["answered_by"] == "v1")

            # ---- 场景 4：立即重开，轮次递增 ----
            print("[场景4] 停止后立即重开新一轮")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid2 = s["round_id"]
            check("新轮 round_id 递增", rid2 == rid1 + 1, f"{rid1} -> {rid2}")
            snap = await status(client)
            check("新轮计数归零",
                  snap["round"]["dispatched"] == 0 and snap["round"]["failures"] == 0)

            # ---- 场景 5：v2 报错 2 次 -> 立即停止 ----
            print("[场景5] 新版连续报错，2 次失败立即停止分流")
            await set_sim(client, mode="error")
            t0 = time.monotonic()
            r1 = await track(client, f"ERR-{rid2}-1")
            check("第1笔失败回落 v1 且 HTTP 200",
                  r1["answered_by"] == "v1" and r1["fallback"] is True)
            check("回落答复确为 v1 数据",
                  r1["data"]["service_version"] == "v1")
            snap = await status(client)
            check("1 次失败后仍在试跑", snap["mode"] == "trial_running", snap["mode"])
            r2 = await track(client, f"ERR-{rid2}-2")
            check("第2笔同样回落 v1", r2["answered_by"] == "v1" and r2["fallback"])
            elapsed = time.monotonic() - t0
            snap = await status(client)
            check("累计 2 次失败立即 stopped",
                  snap["mode"] == "stopped", snap["mode"])
            check("结束原因 failure_limit_reached",
                  snap["round"]["end_reason"] == "failure_limit_reached")
            check("停止判定在两笔请求内完成", elapsed < 10, f"{elapsed:.1f}s")
            r3 = await track(client, f"ERR-{rid2}-3")
            check("停止后后续查询直接 v1", r3["answered_by"] == "v1" and r3["fallback"] is False)
            await reset_sim(client)

            # ---- 场景 6：v2 超时 -> 回落并计失败 ----
            print("[场景6] 新版超时回落旧版并计一次失败")
            await client.post(GW_URL + "/api/trial/start")
            await set_sim(client, mode="slow", delay=3.0)
            t0 = time.monotonic()
            r = await track(client, "SLOW-1")
            dt = time.monotonic() - t0
            check("超时后回落 v1", r["answered_by"] == "v1" and r["fallback"] is True)
            check("网关侧约 2s 触发超时（<4s）", dt < 4, f"{dt:.1f}s")
            snap = await status(client)
            check("超时计 1 次失败", snap["round"]["failures"] == 1,
                  str(snap["round"]["failures"]))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 7：21 笔并发，超额直接走旧版 ----
            print("[场景7] 并发 21 笔：仅 20 笔派新版，超额直接旧版")
            # 给 v2 加小延迟，确保 21 个请求都先完成配额判定，
            # 避免“前 20 笔极速收回触发全量切换、第 21 笔按切换后规则走 v2”的调度窗口
            await set_sim(client, mode="slow", delay=0.3)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid3 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"OVER-{rid3}-{i}") for i in range(21)
            ])
            v2_targets = [x for x in batch if x["target"] == "v2"]
            v1_direct = [x for x in batch if x["target"] == "v1"]
            check("恰好 20 笔派给新版", len(v2_targets) == 20, str(len(v2_targets)))
            check("恰好 1 笔超额直接走旧版", len(v1_direct) == 1, str(len(v1_direct)))
            check("超额笔 target/answered 均为 v1",
                  v1_direct[0]["target"] == "v1" and v1_direct[0]["answered_by"] == "v1")
            check("超额笔直走旧版、未受 v2 延迟拖累（<200ms）",
                  v1_direct[0]["elapsed_ms"] < 200, f"{v1_direct[0]['elapsed_ms']}ms")
            snap = await status(client)
            check("试跑已全量切换", snap["mode"] == "switched", snap["mode"])
            check("20 笔试跑全部收回", snap["round"]["collected"] == 20)
            await reset_sim(client)

            # ---- 场景 8：旧轮迟到结果不计入新轮 ----
            print("[场景8] 旧轮迟到结果隔离")
            await client.post(GW_URL + "/api/trial/stop")  # 结束当前已切换轮
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid4 = s["round_id"]
            await set_sim(client, mode="slow", delay=2.5)
            # 发起一笔占用 rid4 的新版名额，请求在途
            slow_task = asyncio.create_task(track(client, f"LATE-{rid4}-1"))
            await asyncio.sleep(0.4)
            # 立即停止并再开一轮
            await client.post(GW_URL + "/api/trial/stop")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid5 = s["round_id"]
            check("重开后 round_id 再次递增", rid5 == rid4 + 1, f"{rid4} -> {rid5}")
            late = await slow_task
            check("在途请求最终仍回落 v1 答复", late["answered_by"] == "v1")
            check("在途请求携带旧轮 round_id", late["round_id"] == rid4)
            snap = await status(client)
            check("新轮失败数不受旧轮迟到结果影响（仍为 0）",
                  snap["round"]["failures"] == 0, str(snap["round"]["failures"]))
            check("新轮仍处于 trial_running",
                  snap["mode"] == "trial_running", snap["mode"])
            stale_events = [e for e in snap["events"] if e["kind"] == "stale"]
            check("事件流记录了旧轮迟到忽略", len(stale_events) >= 1,
                  str([e["message"] for e in stale_events]))
            await reset_sim(client)

            # ---- 场景 9：回落排队到期 -> 503，仍算一次新版失败 ----
            print("[场景9] 旧版变慢：13 笔回落并发，4 在途、8 排队 1s 到期、1 队满 503")
            await client.post(GW_URL + "/api/trial/stop")
            await reset_sim(client)
            await reset_v1_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid6 = s["round_id"]
            await set_v1_sim(client, mode="slow", delay=1.5)
            await set_sim(client, mode="error")
            t0 = time.monotonic()
            batch = await asyncio.gather(*[
                track_raw(client, f"FB-{rid6}-{i}") for i in range(13)
            ])
            dt = time.monotonic() - t0
            codes = [c for c, _ in batch]
            ok_fb = [b for c, b in batch if c == 200]
            rejected = [b for c, b in batch if c == 503]
            full = [b for b in rejected if b["reason"] == "queue_full"]
            timed_out = [b for b in rejected if b["reason"] == "queue_wait_timeout"]
            check("4 笔回落拿到名额由 v1 答复",
                  len(ok_fb) == 4 and all(b["answered_by"] == "v1" for b in ok_fb),
                  f"200={len(ok_fb)}")
            check("8 笔排队 1s 到期收到 503",
                  len(timed_out) == 8
                  and all(b["reason"] == "queue_wait_timeout" for b in timed_out),
                  f"timeout={len(timed_out)}")
            check("第 13 笔队满立即 503",
                  len(full) == 1 and full[0]["elapsed_ms"] < 300,
                  f"full={len(full)} {[b['elapsed_ms'] for b in full]}")
            check("503 答复带排队耗时 ≈1s",
                  all(950 <= b.get("queue_wait_ms", 0) <= 1300 for b in timed_out),
                  str([b.get("queue_wait_ms") for b in timed_out]))
            check("整批结束用时约 1.5s（在途 v1 延迟）", 1400 <= dt * 1000 <= 2200,
                  f"{int(dt * 1000)}ms")
            await reset_sim(client)
            await reset_v1_sim(client)
            snap = await status(client)
            reqs = [q for q in snap["recent_queries"]
                    if q["tracking_no"].startswith(f"FB-{rid6}-")]
            check("13 笔全部登记在开查轮次 rid6",
                  all(q["round_id"] == rid6 for q in reqs) and len(reqs) == 13,
                  f"{len(reqs)} 笔")
            check("9 笔 503 在查询表里标记 rejected_503",
                  sum(1 for q in reqs if q["outcome"] == "rejected_503") == 9,
                  str({q["outcome"] for q in reqs}))
            reject_reqs = [q for q in reqs if q["outcome"] == "rejected_503"]
            check("503 笔带原因（8 超时 + 1 队满）",
                  sum(1 for q in reject_reqs if "queue_wait_timeout->503" in q["detail"]) == 8
                  and sum(1 for q in reject_reqs if "queue_full->503" in q["detail"]) == 1,
                  str([q["detail"] for q in reject_reqs][:2]))
            check("503 笔排队类别=fallback，且仍记为回落（计失败）",
                  all(q["queue_kind"] == "fallback" and q["fallback"]
                      for q in reject_reqs))
            check("试跑因 2 次失败已停止（503 失败参与计数）",
                  snap["mode"] == "stopped", snap["mode"])
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 9b：直走也走同一套调度，预留名额不被直走占用 ----
            print("[场景9b] 停止态旧版变慢：直走 12 笔并发 -> 2 在途、8 排队、2 队满 503")
            await reset_v1_sim(client)
            await set_v1_sim(client, mode="slow", delay=1.5)
            await asyncio.sleep(0.1)
            t0 = time.monotonic()
            before = (await status(client))["v1_scheduler"]["counters"]
            batch = await asyncio.gather(*[
                track_raw(client, f"DIR-{i}") for i in range(12)
            ])
            dt = time.monotonic() - t0
            ok_dir = [(c, b) for c, b in batch if c == 200]
            rejected = [b for c, b in batch if c == 503]
            check("直走仅 2 笔占用非预留的在途名额",
                  len(ok_dir) == 2 and all(b["queue_kind"] == "direct" for _, b in ok_dir),
                  f"200={len(ok_dir)}")
            full = [b for b in rejected if b["reason"] == "queue_full"]
            timeout = [b for b in rejected if b["reason"] == "queue_wait_timeout"]
            check("8 笔排队 1s 到期 503（queue_wait_timeout）",
                  len(timeout) == 8, f"{len(timeout)}")
            check("2 笔队满立即 503（queue_full）",
                  len(full) == 2 and all(b["elapsed_ms"] < 300 for b in full),
                  f"{len(full)} {[b['elapsed_ms'] for b in full]}")
            check("直走整批约 1.5s 结束", 1400 <= dt * 1000 <= 2200, f"{int(dt * 1000)}ms")
            await reset_v1_sim(client)
            snap = await status(client)
            q = snap["v1_scheduler"]
            check("队列/在途上限为 4/8、直走上限 2",
                  q["max_inflight"] == 4 and q["queue_max"] == 8
                  and q["direct_max_inflight"] == 2,
                  str({k: q[k] for k in ("max_inflight", "queue_max", "direct_max_inflight")}))
            check("调度计数记录了队满与超时拒绝",
                  q["counters"]["rejected_queue_full"] - before["rejected_queue_full"] == 2
                  and q["counters"]["rejected_queue_timeout"] - before["rejected_queue_timeout"] == 8,
                  f"before={before} after={q['counters']}")

            # ---- 场景 10：在途回落排队跨轮，503 仍归属开查时的轮次 ----
            print("[场景10] 回落排队期间停止+重开，503 仍归属开查轮次")
            await reset_sim(client)
            await reset_v1_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid7 = s["round_id"]
            # v2 慢 3s（> 网关 2s 超时）触发回落；旧版慢 1.5s 让回落排队 1s 到期
            await set_sim(client, mode="slow", delay=3.0)
            await set_v1_sim(client, mode="slow", delay=1.5)
            inflight = [
                asyncio.create_task(track_raw(client, f"XROUND-{rid7}-{i}"))
                for i in range(6)
            ]
            # 等 v2 侧约 2s 超时、回落请求开始排队后再停止并重开新轮
            await asyncio.sleep(2.25)
            await client.post(GW_URL + "/api/trial/stop")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid8 = s["round_id"]
            check("重开后轮次递增", rid8 == rid7 + 1, f"{rid7} -> {rid8}")
            outcomes = await asyncio.gather(*inflight)
            await reset_sim(client)
            await reset_v1_sim(client)
            check("所有在途请求携带开查时轮次 rid7",
                  all(b.get("round_id") == rid7 for _, b in outcomes),
                  str([b.get("round_id") for _, b in outcomes]))
            got_503 = [(c, b) for c, b in outcomes if c == 503]
            check("旧轮在途请求出现回落排队 503", len(got_503) >= 1,
                  f"503={len(got_503)}/6")
            check("503 答复体里 round_id 也为开查轮次",
                  all(b.get("round_id") == rid7 for _, b in got_503),
                  str([b.get("round_id") for _, b in got_503]))
            snap = await status(client)
            check("新轮失败计数为 0（旧轮 503 只记为陈旧结果）",
                  snap["round"]["failures"] == 0, str(snap["round"]["failures"]))
            stale = [q for q in snap["recent_queries"]
                     if q["round_id"] == rid7
                     and q["tracking_no"].startswith(f"XROUND-{rid7}-")]
            check("旧轮结果（含 503）均标记 stale_round_ignored",
                  len(stale) == 6 and all("stale_round_ignored" in q["detail"] for q in stale),
                  str([(q["outcome"], q["detail"][:40]) for q in stale]))
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 控制台静态页可访问 ----
            print("[附加] 值班员页面与静态资源")
            r = await client.get(GW_URL + "/")
            check("控制台首页 200", r.status_code == 200)
            check("首页为 HTML", "text/html" in r.headers.get("content-type", ""))
            snap = await status(client)
            check("状态接口带旧版调度快照",
                  "v1_scheduler" in snap and snap["v1_scheduler"]["max_inflight"] == 4,
                  str(snap.get("v1_scheduler", {}).get("max_inflight")))

        print("\n== 全部断言通过 ==")
        return 0
    except AssertionError as exc:
        print(f"\n== 自测失败: {exc} ==", file=sys.stderr)
        return 1
    finally:
        for p in procs:
            p.send_signal(signal.SIGTERM)
        await asyncio.sleep(0.3)
        for p in procs:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

"""旧版回源调度器单元测试（不起 HTTP，直接驱动 V1Scheduler）。

覆盖：
  1. 两类合计在途上限 4、排队上限 8；
  2. 为回落预留 2 个在途名额（直走在途最多 2）；
  3. 同类请求 FIFO；
  4. 有空额时回落优先于排队更早的直走；
  5. 有直走在等时，连续放行 3 笔回落后下一个名额给等得最久的直走；
  6. 队列满立即拒绝（queue_full）；
  7. 排队满 1s 未放行拒绝（queue_wait_timeout）。

用法：python tests/scheduler_test.py
"""
from __future__ import annotations

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from gateway.scheduler import V1QueueRejected, V1Scheduler  # noqa: E402

results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append(("PASS" if cond else "FAIL", name, detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        raise AssertionError(name + " " + detail)


async def drain(task: asyncio.Task) -> object:
    """等待一个 acquire 任务结束，把拒绝异常转成字符串返回。"""
    try:
        return await task
    except V1QueueRejected as exc:
        return exc


async def test_reserve_and_priority() -> None:
    print("[测试1] 直走预留 + 回落优先 + 连续 3 笔让直走")
    s = V1Scheduler(
        max_inflight=4, queue_max=8, wait_timeout=5.0,
        fallback_reserve=2, fallback_burst=3,
    )
    # 直走在途最多 2（4 - 预留 2）
    t1 = await s.acquire("direct", "D1")
    t2 = await s.acquire("direct", "D2")
    check("2 笔直走立即获得名额", t1.queue_wait_ms == 0 and t2.queue_wait_ms == 0)
    check("直走在途=2", s.direct_inflight == 2, str(s.direct_inflight))

    d3 = asyncio.create_task(s.acquire("direct", "D3"))
    await asyncio.sleep(0.02)
    check("第 3 笔直走被挡在队列（预留名额不借给直走）",
          len(s._waiters) == 1 and s._waiters[0].kind == "direct")

    t3 = await s.acquire("fallback", "F1")
    check("回落可立即占用预留名额", t3.queue_wait_ms == 0)
    t4 = await s.acquire("fallback", "F2")
    check("回落继续占到 4 笔在途", t4.queue_wait_ms == 0)
    check("两类合计在途=4", s.in_flight == 4, str(s.in_flight))

    f3 = asyncio.create_task(s.acquire("fallback", "F3"))
    await asyncio.sleep(0.02)
    check("在途满后回落也只能排队", len(s._waiters) == 2, str(len(s._waiters)))

    # 归还一个直走名额：回落优先，尽管 D3 排在 F3 前面
    await s.release("direct")
    ticket = await asyncio.wait_for(f3, timeout=1.0)
    check("空额先给回落（回落优先）", ticket.kind == "fallback")
    check("D3 仍在排队（等得最久的直走）",
          d3.done() is False and s._waiters[0].kind == "direct")

    # 再归还一个直走名额：连续回落 2 笔（F1/F2 放行时已有直走在等，计 2；F3 再 +1 = 3）
    await s.release("direct")
    ticket = await asyncio.wait_for(d3, timeout=1.0)
    check("连续 3 笔回落后下一个名额给等得最久的直走", ticket.kind == "direct")

    # 收尾，释放全部名额
    for kind in ("direct", "direct", "fallback", "fallback", "fallback"):
        await s.release(kind)
    check("全部释放后在途归零", s.in_flight == 0, str(s.in_flight))
    check("调度计数：直走 3 笔、回落 3 笔",
          s.counters["dispatched_direct"] == 3
          and s.counters["dispatched_fallback"] == 3,
          str(s.counters))


async def test_fifo_per_kind() -> None:
    print("[测试2] 同类请求 FIFO")
    s = V1Scheduler(max_inflight=1, queue_max=8, wait_timeout=5.0,
                    fallback_reserve=0, fallback_burst=3)
    await s.acquire("fallback", "F0")
    tasks = [asyncio.create_task(s.acquire("fallback", f"F{i}")) for i in range(1, 4)]
    await asyncio.sleep(0.02)
    check("3 笔回落排队中", s.snapshot()["queued"] == 3, str(s.snapshot()))

    # 逐个归还名额，每次应放行队首那个任务
    pending = set(tasks)
    for i in range(1, 4):
        await s.release("fallback")
        done, pending = await asyncio.wait(pending, timeout=1.0,
                                           return_when=asyncio.FIRST_COMPLETED)
        if not done:
            raise AssertionError(f"归还名额后无人被放行（第 {i} 次）")
        await asyncio.gather(*done)
    disp = [x["tracking_no"] for x in s.snapshot()["recent_dispatches"]
            if x["tracking_no"] in ("F1", "F2", "F3")]
    check("按入队顺序放行 F1,F2,F3", disp == ["F1", "F2", "F3"], str(disp))
    await s.release("fallback")
    check("FIFO 场景在途归零", s.in_flight == 0, str(s.in_flight))


async def test_queue_full_and_timeout() -> None:
    print("[测试3] 队列满立即 503 / 排队满 1s 到期 503")
    s = V1Scheduler(max_inflight=2, queue_max=2, wait_timeout=1.0,
                    fallback_reserve=0, fallback_burst=3)
    t1 = await s.acquire("direct", "D1")
    t2 = await s.acquire("direct", "D2")
    q1 = asyncio.create_task(s.acquire("direct", "Q1"))
    q2 = asyncio.create_task(s.acquire("direct", "Q2"))
    await asyncio.sleep(0.02)
    check("2 笔直走在途、2 笔排队", s.in_flight == 2 and s.snapshot()["queued"] == 2)

    started = time.perf_counter()
    overflow = await drain(asyncio.create_task(s.acquire("direct", "Q3")))
    full_ms = int((time.perf_counter() - started) * 1000)
    check("第 5 笔立即 queue_full 拒绝", isinstance(overflow, V1QueueRejected)
          and overflow.reason == "queue_full", repr(overflow))
    check("队列满立即返回（<50ms）", full_ms < 50, f"{full_ms}ms")

    # 2 笔排队请求在 1s 后到期（在途请求持续 2s）
    started = time.perf_counter()
    rejected = [await drain(q1), await drain(q2)]
    waited_ms = int((time.perf_counter() - started) * 1000)
    check("排队 2 笔均 queue_wait_timeout",
          all(isinstance(x, V1QueueRejected) and x.reason == "queue_wait_timeout"
              for x in rejected), repr(rejected))
    check("排队约 1s 到期（950~1200ms）", 950 <= waited_ms <= 1200, f"{waited_ms}ms")
    check("拒绝时 queue_wait_ms 也约 1s",
          all(950 <= x.wait_ms <= 1200 for x in rejected),
          str([x.wait_ms for x in rejected]))
    check("到期后队列清空", s.snapshot()["queued"] == 0)
    check("拒绝计数正确",
          s.counters["rejected_queue_full"] == 1
          and s.counters["rejected_queue_timeout"] == 2,
          str(s.counters))

    await s.release("direct")
    await s.release("direct")
    check("在途归零", s.in_flight == 0, str(s.in_flight))
    # 超时后的名额没有被泄漏：现在可以立即获得名额
    t = await s.acquire("direct", "AFTER")
    check("到期后容量恢复", t.queue_wait_ms == 0)
    await s.release("direct")


async def test_total_queue_bound() -> None:
    print("[测试4] 两类合计排队上限 8")
    s = V1Scheduler(max_inflight=4, queue_max=8, wait_timeout=0.3,
                    fallback_reserve=2, fallback_burst=3)
    for i in range(2):
        await s.acquire("direct", f"D{i}")
    for i in range(2):
        await s.acquire("fallback", f"F{i}")
    queued = [asyncio.create_task(s.acquire("direct", f"QD{i}")) for i in range(4)]
    queued += [asyncio.create_task(s.acquire("fallback", f"QF{i}")) for i in range(4)]
    await asyncio.sleep(0.02)
    check("两类合计排队 8 笔", s.snapshot()["queued"] == 8,
          str(s.snapshot()["queued"]))
    for i in range(4):
        extra = await drain(asyncio.create_task(s.acquire("direct", f"XD{i}")))
        check(f"第 {9 + i} 笔排队被 queue_full 拒绝",
              isinstance(extra, V1QueueRejected) and extra.reason == "queue_full",
              repr(extra))
    outcomes = [await drain(t) for t in queued]
    check("8 笔排队请求均到期 queue_wait_timeout",
          all(isinstance(x, V1QueueRejected) and x.reason == "queue_wait_timeout"
              for x in outcomes))
    for kind in ("direct", "direct", "fallback", "fallback"):
        await s.release(kind)
    check("收尾在途归零", s.in_flight == 0, str(s.in_flight))


async def main() -> int:
    try:
        await test_reserve_and_priority()
        await test_fifo_per_kind()
        await test_queue_full_and_timeout()
        await test_total_queue_bound()
        print("\n== 调度器全部断言通过 ==")
        return 0
    except AssertionError as exc:
        print(f"\n== 调度器自测失败: {exc} ==", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

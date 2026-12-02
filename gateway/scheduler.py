"""旧版 (v1) 回源调度器。

`/track` 有两类请求最终要调用旧版：
- ``fallback``：新版试跑失败（报错/超时）后回落旧版；
- ``direct``：灰度规则要求直接走旧版（未试跑、已停止、试跑配额超额）。

两类请求共享同一套旧版容量，规则：

1. 两类合计最多 ``max_inflight``（默认 4）笔在途、``queue_max``（默认 8）笔排队。
2. 为回落预留 ``fallback_reserve``（默认 2）个在途名额：直走在途最多
   ``max_inflight - fallback_reserve`` 笔，回落仍可使用全部名额。
3. 同类请求按入队顺序（FIFO）放行；有空额时回落优先。
4. 有直走请求在等时，连续放行 ``fallback_burst``（默认 3）笔回落后，
   下一个名额给等得最久的直走请求，避免直走饿死。
5. 队列已满（含在途）或排队满 ``queue_wait_timeout``（默认 1s）仍未拿到名额，
   调用方应返回 503 并结束这笔查件。

调度器只做名额分配，不负责发 HTTP。调用方拿到 :class:`Ticket` 后必须
在 ``finally`` 中调用 :meth:`V1Scheduler.release`，否则名额会泄漏。
"""
from __future__ import annotations

import asyncio
import os
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Optional


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


class V1QueueRejected(Exception):
    """旧版回源排队被拒绝，调用方应返回 HTTP 503。"""

    def __init__(self, reason: str, wait_ms: int) -> None:
        super().__init__(reason)
        self.reason = reason          # queue_full / queue_wait_timeout
        self.wait_ms = wait_ms        # 已排队时长（队列满时通常为 0）


@dataclass(frozen=True)
class Ticket:
    """一次旧版回源名额。释放时把 kind 传回调度器。"""

    kind: str                     # direct / fallback
    queue_wait_ms: int


@dataclass
class _Waiter:
    kind: str
    tracking_no: str
    round_id: Optional[int]
    enqueued_at: float
    event: asyncio.Event = field(default_factory=asyncio.Event)
    granted: bool = False


class V1Scheduler:
    def __init__(
        self,
        max_inflight: Optional[int] = None,
        queue_max: Optional[int] = None,
        wait_timeout: Optional[float] = None,
        fallback_reserve: Optional[int] = None,
        fallback_burst: Optional[int] = None,
    ) -> None:
        self.max_inflight = max(1, max_inflight if max_inflight is not None
                                else _env_int("V1_MAX_INFLIGHT", 4))
        self.queue_max = max(0, queue_max if queue_max is not None
                             else _env_int("V1_QUEUE_MAX", 8))
        self.wait_timeout = max(0.001, wait_timeout if wait_timeout is not None
                                else _env_float("V1_QUEUE_WAIT_TIMEOUT", 1.0))
        reserve = fallback_reserve if fallback_reserve is not None else _env_int(
            "V1_FALLBACK_RESERVE", 2
        )
        self.fallback_reserve = min(max(0, reserve), self.max_inflight)
        # 预留名额之外的容量才允许直走占用
        self.direct_max_inflight = self.max_inflight - self.fallback_reserve
        self.fallback_burst = max(1, fallback_burst if fallback_burst is not None
                                  else _env_int("V1_FALLBACK_BURST", 3))

        self._lock = asyncio.Lock()
        self._waiters: Deque[_Waiter] = deque()

        self.in_flight = 0
        self.direct_inflight = 0
        self.fallback_inflight = 0
        self._fallback_streak = 0    # 有直走在等时，连续放行的回落笔数
        self._dispatches: Deque[dict] = deque(maxlen=100)
        self.counters = {
            "enqueued": 0,
            "dispatched_direct": 0,
            "dispatched_fallback": 0,
            "rejected_queue_full": 0,
            "rejected_queue_timeout": 0,
        }
        self.max_queued_seen = 0

    # ---------------- 内部（均在 _lock 内调用） ----------------
    def _first_waiter(self, kind: str) -> Optional[_Waiter]:
        for w in self._waiters:
            if w.kind == kind:
                return w
        return None

    def _has_waiting_direct(self) -> bool:
        return any(w.kind == "direct" for w in self._waiters)

    def _can_grant(self, kind: str) -> bool:
        if self.in_flight >= self.max_inflight:
            return False
        if kind == "direct":
            return self.direct_inflight < self.direct_max_inflight
        return True

    def _inc_inflight(self, kind: str) -> None:
        self.in_flight += 1
        if kind == "fallback":
            self.fallback_inflight += 1
            self.counters["dispatched_fallback"] += 1
            # 只有直走正在排队时才累计“连续回落”
            if self._has_waiting_direct():
                self._fallback_streak += 1
            else:
                self._fallback_streak = 0
        else:
            self.direct_inflight += 1
            self.counters["dispatched_direct"] += 1
            self._fallback_streak = 0

    def _record_dispatch(self, kind: str, tracking_no: str, wait_ms: int) -> None:
        self._dispatches.append(
            {
                "at": time.time(),
                "kind": kind,
                "tracking_no": tracking_no,
                "wait_ms": wait_ms,
                # 以下快照用于核对调度规则（回落优先 / 连续 3 笔让直走）
                "streak": self._fallback_streak,
                "in_flight": self.in_flight,
                "direct_in_flight": self.direct_inflight,
                "fallback_in_flight": self.fallback_inflight,
                "queued_direct": sum(1 for w in self._waiters if w.kind == "direct"),
            }
        )

    def _grant_waiter(self, w: _Waiter) -> None:
        self._waiters.remove(w)
        w.granted = True
        wait_ms = self._wait_ms(w)
        self._inc_inflight(w.kind)
        self._record_dispatch(w.kind, w.tracking_no, wait_ms)
        w.event.set()

    def _select_waiter(self) -> Optional[_Waiter]:
        fb = self._first_waiter("fallback")
        direct = self._first_waiter("direct")
        if fb is not None and direct is not None:
            # 回落优先，但连续放过 burst 笔后让最久等待的直走先走
            if self._fallback_streak >= self.fallback_burst and self._can_grant("direct"):
                return direct
            if self._can_grant("fallback"):
                return fb
            if self._can_grant("direct"):
                return direct
            return None
        if fb is not None:
            return fb if self._can_grant("fallback") else None
        if direct is not None:
            return direct if self._can_grant("direct") else None
        return None

    def _dispatch_locked(self) -> None:
        while self.in_flight < self.max_inflight:
            w = self._select_waiter()
            if w is None:
                return
            self._grant_waiter(w)

    def _release_locked(self, kind: str) -> None:
        if self.in_flight > 0:
            self.in_flight -= 1
        if kind == "fallback":
            if self.fallback_inflight > 0:
                self.fallback_inflight -= 1
        else:
            if self.direct_inflight > 0:
                self.direct_inflight -= 1

    @staticmethod
    def _wait_ms(w: _Waiter) -> int:
        return max(0, int((time.perf_counter() - w.enqueued_at) * 1000))

    # ---------------- 对外接口 ----------------
    async def acquire(
        self, kind: str, tracking_no: str, round_id: Optional[int] = None
    ) -> Ticket:
        """申请一个旧版回源名额；拿不到时抛 :class:`V1QueueRejected`。

        队列满会立即拒绝；否则最多等待 ``wait_timeout`` 秒，仍未放行即拒绝。
        """
        if kind not in ("direct", "fallback"):
            raise ValueError(f"unknown v1 queue kind: {kind}")

        # 先把名额决定结果保存在局部变量，再进入等待/到期处理：
        # 不依赖 _Waiter.event 在锁外被置位，避免“到期后才发现名额已批”的竞态。
        ticket: Optional[Ticket] = None
        w: Optional[_Waiter] = None
        async with self._lock:
            if not self._waiters and self._can_grant(kind):
                self._inc_inflight(kind)
                self._record_dispatch(kind, tracking_no, 0)
                ticket = Ticket(kind=kind, queue_wait_ms=0)
            else:
                if len(self._waiters) >= self.queue_max:
                    self.counters["rejected_queue_full"] += 1
                    raise V1QueueRejected("queue_full", 0)
                w = _Waiter(
                    kind=kind,
                    tracking_no=tracking_no,
                    round_id=round_id,
                    enqueued_at=time.perf_counter(),
                )
                self._waiters.append(w)
                self.counters["enqueued"] += 1
                self.max_queued_seen = max(self.max_queued_seen, len(self._waiters))
                # 可能有空闲名额（例如直走受预留限制），立刻按调度规则分配
                self._dispatch_locked()
                if w.granted:
                    ticket = Ticket(kind=kind, queue_wait_ms=self._wait_ms(w))
                    w = None

        if ticket is not None:
            return ticket

        assert w is not None
        try:
            await asyncio.wait_for(w.event.wait(), timeout=self.wait_timeout)
            return Ticket(kind=kind, queue_wait_ms=self._wait_ms(w))
        except asyncio.TimeoutError:
            async with self._lock:
                if w.granted:  # 与超时擦肩而过，名额已经批下来
                    return Ticket(kind=kind, queue_wait_ms=self._wait_ms(w))
                try:
                    self._waiters.remove(w)
                except ValueError:
                    pass
                self.counters["rejected_queue_timeout"] += 1
                raise V1QueueRejected("queue_wait_timeout", self._wait_ms(w))
        except asyncio.CancelledError:
            # 客户端断开等取消：把排队项或已批名额还回去，避免泄漏
            async with self._lock:
                if w.granted:
                    self._release_locked(kind)
                    self._dispatch_locked()
                else:
                    try:
                        self._waiters.remove(w)
                    except ValueError:
                        pass
            raise

    async def release(self, kind: str) -> None:
        """归还名额，并立刻按规则把空额分配给排队请求。"""
        if kind not in ("direct", "fallback"):
            raise ValueError(f"unknown v1 queue kind: {kind}")
        async with self._lock:
            self._release_locked(kind)
            self._dispatch_locked()

    def snapshot(self) -> dict:
        return {
            "max_inflight": self.max_inflight,
            "direct_max_inflight": self.direct_max_inflight,
            "fallback_reserve": self.fallback_reserve,
            "queue_max": self.queue_max,
            "queue_wait_timeout_s": self.wait_timeout,
            "fallback_burst": self.fallback_burst,
            "in_flight": self.in_flight,
            "direct_in_flight": self.direct_inflight,
            "fallback_in_flight": self.fallback_inflight,
            "fallback_streak": self._fallback_streak,
            "queued": len(self._waiters),
            "queued_direct": sum(1 for w in self._waiters if w.kind == "direct"),
            "queued_fallback": sum(1 for w in self._waiters if w.kind == "fallback"),
            "max_queued_seen": self.max_queued_seen,
            "counters": dict(self.counters),
            "recent_dispatches": list(self._dispatches)[-30:],
        }


scheduler = V1Scheduler()

"""旧版 (v1) 包裹轨迹样例服务。

行为默认固定成功返回旧版格式的轨迹数据；为了让值班员演练“旧版回源变慢”时的
排队/回落争用，可通过控制面给旧版注入延迟（仍不走故障/报错，保证答复可用）：

  normal : 正常返回
  slow   : 延迟指定秒数后正常返回

控制方式：POST /control/simulate，GET /control/simulate，POST /control/reset。
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, Query
from pydantic import BaseModel, Field

SERVICE_VERSION = "v1"

SimMode = Literal["normal", "slow"]


class SimConfig(BaseModel):
    mode: SimMode = "normal"
    delay: float = Field(default=0.0, ge=0.0, le=60.0, description="slow 模式下的延迟秒数")


app = FastAPI(title="parcel-tracking-v1", version="1.0.0")

STARTED_AT = datetime.now(timezone.utc).isoformat()

# 单进程内的旧版延迟注入状态
_state: SimConfig = SimConfig()


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": SERVICE_VERSION,
        "started_at": STARTED_AT,
        "simulation": _state.model_dump(),
    }


@app.get("/control/simulate")
def get_simulation() -> dict:
    return _state.model_dump()


@app.post("/control/simulate")
def set_simulation(cfg: SimConfig) -> dict:
    global _state
    _state = cfg
    return {"applied": True, "simulation": _state.model_dump()}


@app.post("/control/reset")
def reset_simulation() -> dict:
    global _state
    _state = SimConfig()
    return {"applied": True, "simulation": _state.model_dump()}


@app.get("/track")
async def track(tracking_no: str = Query(..., description="包裹单号")) -> dict:
    if _state.mode == "slow" and _state.delay > 0:
        await asyncio.sleep(_state.delay)

    now = datetime.now(timezone.utc).isoformat()
    return {
        "tracking_no": tracking_no,
        "service_version": SERVICE_VERSION,
        "status": "in_transit",
        "events": [
            {"time": now, "location": "旧版-杭州转运中心", "desc": "包裹已发出"},
            {"time": now, "location": "旧版-上海派送站", "desc": "运输中"},
        ],
        "served_by": f"{SERVICE_VERSION}-{os.getenv('HOSTNAME', 'local')}",
    }

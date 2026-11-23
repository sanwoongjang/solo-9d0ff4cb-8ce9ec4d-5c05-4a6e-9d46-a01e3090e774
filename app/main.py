"""FastAPI 入口：模拟 Kubernetes 转码服务的副本伸缩。

在 /docs 打开 Swagger UI 即可上报、查询并发布演练用 Deployment 清单。
"""
import os

from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from app.manifest import ManifestError
from app.scaler import (MIN_REPLICAS, VIDEOS_PER_REPLICA, Scaler,
                        StaleRevision)

DB_PATH = os.environ.get("SCALER_DB", "./scaler.db")
MANIFEST_PATH = os.environ.get("SCALER_MANIFEST", "./deployment.yaml")

app = FastAPI(
    title="短视频转码副本伸缩模拟器",
    version="1.1.0",
    description=(
        f"每 {VIDEOS_PER_REPLICA} 个待转视频需一个副本（向上取整，至少 {MIN_REPLICAS} 个）。\n\n"
        "- **POST /roster**：值班员更新就绪 Pod 名单（产生新版号并重新累计）\n"
        "- **POST /reports**：监控每轮上报各 Pod 待转数（附轮号和名单版号）\n"
        "- **GET /target**：查询目标副本数、伸缩编号及调整原因\n"
        "- **POST /publish**：按伸缩编号把编号+副本数发布到共享卷 Deployment 清单\n"
        "- **GET /manifest**：读取共享卷清单，对照编号与副本数\n"
        "- **GET /state /events /roster /publications**：查询累计状态、调整历史、名单、发布记录"
    ),
)
scaler = Scaler(DB_PATH, MANIFEST_PATH)


class RosterIn(BaseModel):
    pods: list[str] = Field(..., min_length=1, description="就绪 Pod 名单，如 [\"pod-a\",\"pod-b\"]")


class ReportIn(BaseModel):
    roster_version: int = Field(..., ge=0, description="名单版号")
    round: int = Field(..., ge=1, description="监控轮号")
    pod: str = Field(..., min_length=1, description="Pod 名称")
    pending: int = Field(..., ge=0, description="该 Pod 待转视频数")


class PublishIn(BaseModel):
    revision: int = Field(..., ge=0, description="要发布的伸缩编号（取自 GET /target）")
    fault: str | None = Field(
        default=None,
        description="仅 SCALER_TEST_MODE=1 的演练环境可用："
                    "fail_before_replace（替换前写入失败）| crash_after_replace（替换后立即退出）")


@app.post("/roster", summary="值班员更新就绪 Pod 名单")
def update_roster(body: RosterIn):
    """名单内容变化时版号 +1，连续低负载累计清零；内容不变则幂等返回。"""
    try:
        return scaler.update_roster(body.pods)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/roster", summary="查询当前就绪名单及版号")
def get_roster():
    return scaler.get_roster()


@app.post("/reports", summary="监控上报某 Pod 一轮的待转数")
def submit_report(body: ReportIn):
    """过期名单 / 重报 / 迟到的旧轮返回 outcome=ignored，不改变目标和累计。"""
    return scaler.submit_report(body.roster_version, body.round, body.pod, body.pending)


@app.get("/target", summary="查询目标副本数、伸缩编号及最近一次调整原因")
def get_target():
    return scaler.get_target()


@app.get("/state", summary="查询累计状态（当前轮上报明细、低负载累计）")
def get_state():
    return scaler.get_state()


@app.get("/events", summary="查询伸缩与名单变更历史")
def get_events(limit: int = 50):
    return scaler.get_events(limit)


@app.post("/publish", summary="按伸缩编号发布 Deployment 清单到共享卷")
def publish(body: PublishIn):
    """编号必须是当前编号（即使副本数已变回原值，旧编号也拒绝）。

    编号已发布过则直接返回记录，清单不再改写；替换前的任何失败都保留上一份清单。
    """
    fault = body.fault if os.environ.get("SCALER_TEST_MODE") == "1" else None
    if body.fault and fault is None:
        raise HTTPException(status_code=422, detail="fault 仅在 SCALER_TEST_MODE=1 时可用")
    try:
        return scaler.publish_target(body.revision, fault)
    except StaleRevision as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ManifestError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/manifest", summary="读取共享卷清单并对照编号与副本数")
def get_manifest():
    return scaler.get_manifest()


@app.get("/manifest/raw", summary="读取共享卷清单原文（YAML）",
         response_class=PlainTextResponse)
def get_manifest_raw():
    man = scaler.get_manifest()["manifest"]
    if not man.get("exists"):
        raise HTTPException(status_code=404, detail="清单尚未发布")
    if "content" not in man:
        raise HTTPException(status_code=500, detail=man.get("error", "清单不可读"))
    return PlainTextResponse(man["content"], media_type="application/yaml")


@app.get("/publications", summary="查询已发布的伸缩编号记录")
def get_publications(limit: int = 50):
    return scaler.get_publications(limit)


@app.post("/admin/reset", summary="重置全部状态并删除清单（演示/测试辅助）")
def reset():
    return scaler.reset()

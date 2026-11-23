"""演练用 Deployment 清单的生成、原子替换与读取。

清单放在与 SQLite 相同的共享卷上（compose 中为 /data/deployment.yaml），
每条清单同时记录伸缩编号（annotation）和副本数（spec.replicas）。

写入流程：
1. 先在目标目录写临时文件并 fsync —— 失败时原清单完全不受影响；
2. 校验编号后 os.replace 原子替换 —— 读者要么看到旧清单，要么看到新清单；
3. fsync 目录，保证替换落盘。

故障注入只经 ``POST /publish`` 的 ``fault`` 字段传入（且仅 ``SCALER_TEST_MODE=1``
时生效），仅供中断/重试演练，正常请求不触发。
"""
from __future__ import annotations

import hashlib
import os
import time
import uuid
from datetime import datetime, timezone

import yaml

DEPLOYMENT_NAME = "transcode-worker"
ANNOTATION_REVISION = "transcode-scaler/revision"
ANNOTATION_REPLICAS = "transcode-scaler/replicas"
ANNOTATION_PUBLISHED_AT = "transcode-scaler/published-at"
ANNOTATION_ROSTER_VERSION = "transcode-scaler/roster-version"
ANNOTATION_REASON = "transcode-scaler/reason"


class ManifestError(RuntimeError):
    """清单写入失败（原清单保持不变）。"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _as_int(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


class ManifestStore:
    def __init__(self, path: str):
        self.path = os.path.abspath(path)
        self.directory = os.path.dirname(self.path)
        os.makedirs(self.directory, exist_ok=True)
        self._cleanup_temp_files()

    # ---------------------------------------------------------------- 生成

    @staticmethod
    def render(revision: int, replicas: int, roster_version: int,
               reason: str, published_at: str) -> str:
        """生成一份 Kubernetes Deployment 清单（YAML）。"""
        doc = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": DEPLOYMENT_NAME,
                "labels": {"app": DEPLOYMENT_NAME},
                "annotations": {
                    ANNOTATION_REVISION: str(revision),
                    ANNOTATION_REPLICAS: str(replicas),
                    ANNOTATION_PUBLISHED_AT: published_at,
                    ANNOTATION_ROSTER_VERSION: str(roster_version),
                    ANNOTATION_REASON: reason,
                },
            },
            "spec": {
                "replicas": replicas,
                "selector": {"matchLabels": {"app": DEPLOYMENT_NAME}},
                "template": {
                    "metadata": {"labels": {"app": DEPLOYMENT_NAME}},
                    "spec": {
                        "containers": [
                            {
                                "name": "transcoder",
                                "image": "transcode-worker:drill",
                            }
                        ]
                    },
                },
            },
        }
        return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)

    # ---------------------------------------------------------------- 写入

    def _temp_path(self) -> str:
        return os.path.join(
            self.directory,
            f".{os.path.basename(self.path)}.tmp.{os.getpid()}.{uuid.uuid4().hex}",
        )

    def prepare(self, content: str, fault: str | None = None) -> str:
        """把新清单写到同目录临时文件并 fsync，不触碰当前清单。

        ``fault="slow_prepare"`` 仅供演练：在落临时文件前停顿，用来验证准备期间
        监控仍可上报并改变目标。
        """
        if fault == "slow_prepare":
            time.sleep(int(os.environ.get("SCALER_TEST_SLOW_PREPARE_MS", "1500")) / 1000.0)
        tmp = self._temp_path()
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(content)
                    f.flush()
                    os.fsync(f.fileno())
            except Exception:
                os.unlink(tmp)
                raise
        except OSError as exc:
            raise ManifestError(f"准备临时清单失败：{exc}") from exc
        return tmp

    def commit(self, tmp_path: str, fault: str | None = None) -> None:
        """原子替换当前清单。替换前的任何失败都保留上一份清单。

        ``fault`` 仅由演练测试传入（正常请求不会带）：
        - ``fail_before_replace``：模拟替换前写入失败；
        - ``crash_after_replace``：清单已替换后进程立即退出。
        """
        try:
            if fault == "fail_before_replace":
                raise ManifestError("演练注入：替换前写入失败，保留上一份清单")
            os.replace(tmp_path, self.path)
            self._fsync_directory()
            if fault == "crash_after_replace":
                # 模拟“清单已替换、服务来不及响应就退出”
                os._exit(99)
        except ManifestError:
            self._unlink_quietly(tmp_path)
            raise
        except OSError as exc:
            self._unlink_quietly(tmp_path)
            raise ManifestError(f"替换清单失败：{exc}") from exc

    def _fsync_directory(self) -> None:
        try:
            fd = os.open(self.directory, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _unlink_quietly(path: str) -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    def discard(self, tmp_path: str) -> None:
        self._unlink_quietly(tmp_path)

    def _cleanup_temp_files(self) -> None:
        prefix = f".{os.path.basename(self.path)}.tmp."
        try:
            names = os.listdir(self.directory)
        except OSError:
            return
        for name in names:
            if name.startswith(prefix):
                self._unlink_quietly(os.path.join(self.directory, name))

    def remove(self) -> None:
        """删除清单与残留临时文件（仅供 /admin/reset 演示/测试使用）。"""
        self._cleanup_temp_files()
        self._unlink_quietly(self.path)

    # ---------------------------------------------------------------- 读取

    def read(self) -> dict:
        """读取并解析清单；文件不存在或损坏时也返回结构化结果。"""
        try:
            st = os.stat(self.path)
            with open(self.path, "r", encoding="utf-8") as f:
                content = f.read()
        except FileNotFoundError:
            return {"exists": False, "valid": False, "path": self.path}
        except OSError as exc:
            return {
                "exists": True,
                "valid": False,
                "path": self.path,
                "error": f"读取清单失败：{exc}",
            }

        result = {
            "exists": True,
            "valid": False,
            "path": self.path,
            "sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
            "size": len(content.encode("utf-8")),
            "mtime": datetime.fromtimestamp(
                st.st_mtime, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "content": content,
        }
        try:
            doc = yaml.safe_load(content)
        except yaml.YAMLError as exc:
            result["error"] = f"清单不是合法 YAML：{exc}"
            return result
        if not isinstance(doc, dict):
            result["error"] = "清单顶层必须是对象"
            return result

        metadata = doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {}
        annotations = (metadata.get("annotations")
                       if isinstance(metadata.get("annotations"), dict) else {})
        spec = doc.get("spec") if isinstance(doc.get("spec"), dict) else {}

        revision = _as_int(annotations.get(ANNOTATION_REVISION))
        spec_replicas = _as_int(spec.get("replicas"))
        annotation_replicas = _as_int(annotations.get(ANNOTATION_REPLICAS))
        roster_version = _as_int(annotations.get(ANNOTATION_ROSTER_VERSION))

        result.update({
            "kind": doc.get("kind"),
            "name": metadata.get("name"),
            "revision": revision,
            "replicas": spec_replicas,
            "annotation_replicas": annotation_replicas,
            "published_at": annotations.get(ANNOTATION_PUBLISHED_AT),
            "roster_version": roster_version,
            "reason": annotations.get(ANNOTATION_REASON),
        })

        if doc.get("kind") != "Deployment":
            result["error"] = "清单 kind 不是 Deployment"
        elif revision is None:
            result["error"] = f"缺少 {ANNOTATION_REVISION} annotation"
        elif spec_replicas is None:
            result["error"] = "缺少 spec.replicas"
        elif annotation_replicas is not None and annotation_replicas != spec_replicas:
            result["error"] = (
                f"编号副本数 annotation {annotation_replicas} 与 spec.replicas "
                f"{spec_replicas} 不一致")
        else:
            result["valid"] = True
        return result

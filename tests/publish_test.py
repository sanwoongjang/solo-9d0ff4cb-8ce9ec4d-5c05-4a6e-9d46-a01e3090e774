#!/usr/bin/env python3
"""伸缩编号与 Deployment 清单发布专项测试（含中断和重试）。

脚本自行启动 uvicorn（临时数据库 + 临时共享卷目录），仅依赖标准库：

    python3 tests/publish_test.py

覆盖：
- 目标每变一次换一个编号；目标不变不换号
- 按编号发布：清单同时写入编号 annotation 与 spec.replicas
- 准备清单期间监控仍可上报；目标随后变化时旧编号被拒（409）
- 副本数已变回原值时，未发布过的旧编号仍被拒
- 编号已发布则重试直接返回记录，清单不被改写（sha/修改时间不变）
- 替换前写入失败：上一份清单仍可读且内容不变
- 清单已替换后进程退出：重启后仍查得到编号，重试同一编号无需重写
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAILURES = []
PORT = None
BASE = None
PROC = None
WORKDIR = None
DB = None
MANIFEST = None
LOGF = None


# ---------------------------------------------------------------- 服务器管理

def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_server(extra_env=None):
    global PROC, BASE
    env = dict(os.environ)
    env.update({
        "SCALER_DB": DB,
        "SCALER_MANIFEST": MANIFEST,
        "SCALER_TEST_MODE": "1",
        "SCALER_TEST_SLOW_PREPARE_MS": "1200",
    })
    env.update(extra_env or {})
    LOGF.write(f"\n--- start server port={PORT} env={extra_env or {}} ---\n".encode())
    LOGF.flush()
    PROC = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=LOGF, stderr=subprocess.STDOUT)
    for _ in range(150):
        if PROC.poll() is not None:
            raise RuntimeError(f"服务启动即退出，退出码 {PROC.returncode}")
        try:
            urllib.request.urlopen(BASE + "/openapi.json", timeout=1).read()
            return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("服务未在超时内就绪")


def stop_server():
    global PROC
    if PROC is not None and PROC.poll() is None:
        PROC.terminate()
        try:
            PROC.wait(timeout=10)
        except subprocess.TimeoutExpired:
            PROC.kill()
            PROC.wait(timeout=10)
    PROC = None


def wait_exit(timeout=10):
    try:
        return PROC.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        stop_server()
        return None


# ---------------------------------------------------------------- HTTP

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw.decode(errors="replace")}


def get_text(path):
    with urllib.request.urlopen(BASE + path, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8")


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  | {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def reset():
    status, _ = call("POST", "/admin/reset")
    assert status == 200


def target():
    return call("GET", "/target")[1]


def manifest():
    return call("GET", "/manifest")[1]


def report(v, rnd, pod, pending):
    return call("POST", "/reports", {
        "roster_version": v, "round": rnd, "pod": pod, "pending": pending})[1]


def build_revision(v, pods, round_no, pending_by_pod):
    """一轮里按顺序上报，返回最后一个响应。"""
    last = None
    for pod, pending in zip(pods, pending_by_pod):
        last = report(v, round_no, pod, pending)
    return last


def grow_to_three(v, pods, round_no=1):
    """通过漏报扩容把目标从 1 扩到 3（返回新编号）。"""
    return report(v, round_no, pods[0], 25)["revision"]


# ---------------------------------------------------------------- 场景

def scenario_revision_numbering():
    print("场景 A：目标每变一次换一个编号，目标不变不换号")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]["roster_version"]
    t0 = target()
    check("初始编号为 0", t0["revision"] == 0, f"revision={t0['revision']}")

    r = report(v, 1, "a", 25)
    check("扩容 1→3 得到编号 1", r["target"] == 3 and r["revision"] == 1
          and r["scaling"]["revision"] == 1, f"target={r['target']} rev={r['revision']}")

    r = report(v, 1, "b", 0)
    r = report(v, 1, "c", 0)
    check("报齐且建议与目标一致，不换号",
          r["target"] == 3 and r["revision"] == 1 and r["scaling"] is None,
          f"target={r['target']} rev={r['revision']}")

    v2 = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]
    check("提交相同名单不升版号、不换伸缩编号",
          v2["changed"] is False and target()["revision"] == 1)

    ev = call("GET", "/events")[1]["events"]
    scale_events = [e for e in ev if e["kind"] in ("scale_up", "scale_down")]
    check("事件流记录编号", len(scale_events) == 1 and scale_events[0]["revision"] == 1)


def scenario_publish_basic():
    print("场景 B：按编号发布，编号与副本数一起写入清单")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]["roster_version"]
    rev = grow_to_three(v, ["a", "b", "c"])
    status, body = call("POST", "/publish", {"revision": rev})
    check("发布当前编号成功", status == 200 and body["status"] == "published",
          f"status={status} body={body}")
    check("发布记录含编号与副本数", body.get("revision") == rev and body.get("replicas") == 3)

    man = manifest()
    m = man["manifest"]
    check("清单存在且解析有效", m["exists"] and m["valid"], str(m.get("error", "")))
    check("清单编号 annotation 等于发布编号", m["revision"] == rev, f"rev={m['revision']}")
    check("清单 spec.replicas 等于目标", m["replicas"] == 3 and m["replicas"] == man["target"])
    check("清单副本数 annotation 与 spec 一致",
          m["annotation_replicas"] == m["replicas"] == 3)
    check("清单 kind 为 Deployment", m["kind"] == "Deployment")
    check("对照检查全部通过", all(man["checks"].values()), str(man["checks"]))

    status, raw = get_text("/manifest/raw")
    check("清单原文可读且含 Deployment", status == 200 and "kind: Deployment" in raw
          and f"transcode-scaler/revision: '{rev}'" in raw)

    pubs = call("GET", "/publications")[1]["publications"]
    check("发布记录可查", [p["revision"] for p in pubs] == [rev])


def scenario_retry_no_rewrite():
    print("场景 C：已发布编号重试直接返回，不再改写清单")
    man_before = manifest()["manifest"]
    rev = man_before["revision"]
    status, body = call("POST", "/publish", {"revision": rev})
    check("重试返回 already_published", status == 200 and body["status"] == "already_published",
          f"status={status} body={body}")
    check("重试返回的编号与副本数不变", body["revision"] == rev and body["replicas"] == 3)
    man_after = manifest()["manifest"]
    check("清单内容未被改写", man_after["sha256"] == man_before["sha256"]
          and man_after["mtime"] == man_before["mtime"],
          f"sha {man_before['sha256'][:12]} -> {man_after['sha256'][:12]}")


def scenario_old_revision_rejected():
    print("场景 D：副本数变回原值后，未发布过的旧编号仍被拒绝")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]["roster_version"]
    rev1 = report(v, 1, "a", 25)["revision"]           # 1→3，编号 1（暂不发布）
    check("扩到 3，编号 1", target()["target"] == 3 and rev1 == 1)
    build_revision(v, ["a", "b", "c"], 2, [1, 1, 1])
    last = build_revision(v, ["a", "b", "c"], 3, [1, 1, 1])
    rev2 = last["revision"]
    check("连续两轮低负载缩到 1，编号 2", last["target"] == 1 and rev2 == rev1 + 1,
          f"target={last['target']} rev={rev2}")
    last = report(v, 4, "a", 25)
    rev3 = last["revision"]
    check("再次扩到 3，编号 3", last["target"] == 3 and rev3 == rev2 + 1,
          f"target={last['target']} rev={rev3}")

    status, body = call("POST", "/publish", {"revision": rev1})
    check("旧编号（副本数 3 == 当前目标 3，且从未发布）被拒 409",
          status == 409, f"status={status} detail={body.get('detail')}")
    check("拒绝信息说明当前编号", str(rev3) in str(body.get("detail")))

    status, body = call("POST", "/publish", {"revision": rev3})
    check("当前编号发布成功", status == 200 and body["status"] == "published"
          and body["replicas"] == 3)
    check("被拒不产生发布记录", rev1 not in
          [p["revision"] for p in call("GET", "/publications")[1]["publications"]])

    # 已发布编号在目标再次变化后重试：仍直接返回结果（清单上就是该编号）
    last = report(v, 5, "a", 40)
    sha_before = manifest()["manifest"]["sha256"]
    check("目标再次变化产生更高编号", last["revision"] == rev3 + 1,
          f"rev={last['revision']}")
    status, body = call("POST", "/publish", {"revision": rev3})
    check("已发布编号重试仍返回 already_published（不因过期报错）",
          status == 200 and body["status"] == "already_published" and body["replicas"] == 3,
          f"status={status} body={body}")
    check("该重试未改写清单", manifest()["manifest"]["sha256"] == sha_before)


def scenario_fail_before_replace():
    print("场景 E：替换前写入失败，上一份清单仍可读")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]["roster_version"]
    rev1 = grow_to_three(v, ["a", "b", "c"])
    call("POST", "/publish", {"revision": rev1})
    before = manifest()["manifest"]
    check("先发布一份清单", before["valid"] and before["revision"] == rev1)

    build_revision(v, ["a", "b", "c"], 2, [1, 1, 1])
    last = build_revision(v, ["a", "b", "c"], 3, [1, 1, 1])
    rev2 = last["revision"]
    check("目标缩回 1，产生新编号", last["target"] == 1 and rev2 == rev1 + 1)

    status, body = call("POST", "/publish",
                        {"revision": rev2, "fault": "fail_before_replace"})
    check("替换前失败返回 500", status == 500, f"status={status} detail={body.get('detail')}")
    after = manifest()["manifest"]
    check("上一份清单仍可读且内容不变", after["valid"] and after["sha256"] == before["sha256"],
          f"rev={after['revision']}")
    check("失败未留下临时文件", not [n for n in os.listdir(WORKDIR)
                                     if n.startswith(".deployment.yaml.tmp.")])
    check("失败未写入发布记录", rev2 not in
          [p["revision"] for p in call("GET", "/publications")[1]["publications"]])

    status, body = call("POST", "/publish", {"revision": rev2})
    check("故障解除后同编号可正常发布", status == 200 and body["status"] == "published")
    now = manifest()
    check("新清单编号与副本数正确", now["manifest"]["revision"] == rev2
          and now["manifest"]["replicas"] == 1 and all(now["checks"].values()),
          str(now["checks"]))


def scenario_prepare_concurrent_report():
    print("场景 F：准备清单期间监控仍可上报，目标变化后旧编号被拒")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b"]})[1]["roster_version"]
    rev1 = report(v, 1, "a", 25)["revision"]  # 目标 1→3
    call("POST", "/publish", {"revision": rev1})
    before = manifest()["manifest"]

    last = report(v, 2, "a", 40)  # 3→4，编号 2（尚未发布）
    rev2 = last["revision"]
    check("再扩到 4，产生编号 2", last["target"] == 4 and rev2 == rev1 + 1,
          f"target={last['target']} rev={rev2}")

    results = {}

    def slow_publish():
        results["publish"] = call("POST", "/publish",
                                  {"revision": rev2, "fault": "slow_prepare"})

    threading.Thread(target=slow_publish).start()
    time.sleep(0.4)  # 发布已进入准备阶段（停顿 1.2s），尚未提交
    r = report(v, 3, "a", 60)
    results["report"] = r
    check("准备期间上报被受理并改变目标", r["outcome"] == "accepted"
          and r["target"] == 6 and r["revision"] == rev2 + 1,
          f"target={r['target']} rev={r['revision']}")
    # 等待慢发布收尾
    for _ in range(100):
        if "publish" in results:
            break
        time.sleep(0.1)
    status, body = results["publish"]
    check("提交前复核发现编号已过期，返回 409", status == 409,
          f"status={status} detail={body.get('detail')}")
    after = manifest()["manifest"]
    check("旧清单未被改动", after["sha256"] == before["sha256"])
    check("被拒后无发布记录", rev2 not in
          [p["revision"] for p in call("GET", "/publications")[1]["publications"]])

    status, body = call("POST", "/publish", {"revision": target()["revision"]})
    check("改按新编号发布成功", status == 200 and body["status"] == "published"
          and body["replicas"] == target()["target"])


def scenario_crash_after_replace():
    print("场景 G：清单已替换后进程退出，重启后查得到编号且重试不重写")
    reset()
    v = call("POST", "/roster", {"pods": ["a", "b", "c"]})[1]["roster_version"]
    rev1 = grow_to_three(v, ["a", "b", "c"])
    call("POST", "/publish", {"revision": rev1})
    build_revision(v, ["a", "b", "c"], 2, [1, 1, 1])
    last = build_revision(v, ["a", "b", "c"], 3, [1, 1, 1])
    rev2 = last["revision"]
    check("准备发布新编号", last["target"] == 1 and rev2 == rev1 + 1)

    try:
        call("POST", "/publish", {"revision": rev2, "fault": "crash_after_replace"})
        check("进程在替换后退出", False, "请求意外返回")
    except (urllib.error.URLError, ConnectionError, OSError) as exc:
        check("进程在响应前退出", True, type(exc).__name__)
    code = wait_exit()
    check("服务进程已退出（退出码 99）", code == 99, f"code={code}")

    manifest_on_disk = ManifestStoreRead()
    check("共享卷上已是新清单", manifest_on_disk["revision"] == rev2
          and manifest_on_disk["replicas"] == 1, str(manifest_on_disk.get("error", "")))
    sha_on_disk = manifest_on_disk["sha256"]

    start_server()
    pubs = call("GET", "/publications")[1]["publications"]
    revisions = [p["revision"] for p in pubs]
    check("重启后仍能查到已发布的编号", rev2 in revisions, f"revisions={revisions}")
    recovered = next(p for p in pubs if p["revision"] == rev2)
    check("恢复记录与清单一致", recovered["replicas"] == 1
          and recovered["sha256"] == sha_on_disk)

    status, body = call("POST", "/publish", {"revision": rev2})
    check("重试同一编号直接返回结果", status == 200 and body["status"] == "already_published",
          f"status={status} body={body}")
    check("重试返回的副本数正确", body["replicas"] == 1)
    after = manifest()["manifest"]
    check("重试未改写清单", after["sha256"] == sha_on_disk)
    check("重启后清单对照通过", after["valid"] and all(manifest()["checks"].values()))


def ManifestStoreRead():
    """独立读取共享卷清单，不依赖服务进程。"""
    sys.path.insert(0, ROOT)
    from app.manifest import ManifestStore
    return ManifestStore(MANIFEST).read()


# ---------------------------------------------------------------- 入口

def main():
    global PORT, BASE, WORKDIR, DB, MANIFEST, LOGF
    PORT = free_port()
    BASE = f"http://127.0.0.1:{PORT}"
    WORKDIR = tempfile.mkdtemp(prefix="scaler-publish-")
    DB = os.path.join(WORKDIR, "scaler.db")
    MANIFEST = os.path.join(WORKDIR, "deployment.yaml")
    LOGF = open(os.path.join(WORKDIR, "server.log"), "wb")
    print(f"临时目录 {WORKDIR}\n服务 {BASE}")
    start_server()
    try:
        scenario_revision_numbering()
        scenario_publish_basic()
        scenario_retry_no_rewrite()
        scenario_old_revision_rejected()
        scenario_fail_before_replace()
        scenario_prepare_concurrent_report()
        scenario_crash_after_replace()
    finally:
        stop_server()
        LOGF.close()
    print()
    if FAILURES:
        print(f"失败 {len(FAILURES)} 项: {FAILURES}")
        print(f"服务日志：{os.path.join(WORKDIR, 'server.log')}")
        return 1
    print("发布/编号专项场景全部通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())

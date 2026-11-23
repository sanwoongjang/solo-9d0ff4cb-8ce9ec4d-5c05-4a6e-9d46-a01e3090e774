"""转码服务副本伸缩状态机，状态持久化在 SQLite。

规则：
- 每 VIDEOS_PER_REPLICA 个待转视频需一个副本，向上取整，至少 MIN_REPLICAS 个。
- 漏报扩容：某轮未报齐时，只要已知积压超出当前目标容量即按已知积压扩容。
- 缩容：就绪数等于目标，且轮号连续的两轮都报齐、都建议缩容，取两轮建议的较大值。
- 名单或目标变更后重新累计（连续低负载计数清零）。
- 过期名单 / 重报 / 迟到的旧轮（含并发到达）不改变目标和累计：
  全局锁 + BEGIN IMMEDIATE 事务串行化写入，UNIQUE(version, round, pod) 兜底幂等。
- 伸缩编号：每次目标副本数变化，``state.revision`` 单调 +1。编号不因目标
  变回原值而复用；发布清单必须携带编号，且提交前复核仍是当前编号。
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import threading
from datetime import datetime, timezone

from app.manifest import ManifestStore

VIDEOS_PER_REPLICA = 10  # 每 10 个待转视频需一个副本
MIN_REPLICAS = 1         # 至少留一个


class StaleRevision(ValueError):
    """发布时携带的伸缩编号已不是当前编号。"""

_SCHEMA = """
CREATE TABLE IF NOT EXISTS rosters (
    version     INTEGER PRIMARY KEY,
    pods        TEXT NOT NULL,          -- JSON 数组，就绪 Pod 名单
    created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reports (
    roster_version INTEGER NOT NULL,
    round          INTEGER NOT NULL,
    pod            TEXT NOT NULL,
    pending        INTEGER NOT NULL,
    received_at    TEXT NOT NULL,
    PRIMARY KEY (roster_version, round, pod)   -- 重报幂等兜底
);
CREATE TABLE IF NOT EXISTS state (
    id                  INTEGER PRIMARY KEY CHECK (id = 1),
    target              INTEGER NOT NULL,
    revision            INTEGER NOT NULL DEFAULT 0,  -- 伸缩编号，目标每变一次 +1
    roster_version      INTEGER NOT NULL,
    max_round_seen      INTEGER,        -- 当前名单版本下已见到的最大轮号
    last_complete_round INTEGER,        -- 连续低负载累计：上一报齐轮号
    last_suggestion     INTEGER,        -- 连续低负载累计：上一报齐轮建议副本数
    reason              TEXT NOT NULL,  -- 最近一次目标/名单调整原因
    updated_at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ts             TEXT NOT NULL,
    kind           TEXT NOT NULL,       -- scale_up | scale_down | roster_update
    old_target     INTEGER NOT NULL,
    new_target     INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    round          INTEGER,
    revision       INTEGER,             -- 伸缩编号变更后的值，名单变更时为当时编号
    reason         TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS publications (
    revision       INTEGER PRIMARY KEY,  -- 已发布的伸缩编号，重复发布不再改写清单
    replicas       INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    reason         TEXT NOT NULL,
    published_at   TEXT NOT NULL,
    sha256         TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _suggest(backlog: int) -> int:
    """按积压量计算建议副本数：每 10 个一个，向上取整，至少 1 个。"""
    return max(MIN_REPLICAS, math.ceil(backlog / VIDEOS_PER_REPLICA))


class Scaler:
    """副本伸缩状态机。所有写操作在全局锁 + BEGIN IMMEDIATE 事务内完成。"""

    def __init__(self, db_path: str, manifest_path: str):
        self._db_path = db_path
        self._manifest = ManifestStore(manifest_path)
        self._lock = threading.Lock()
        directory = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(directory, exist_ok=True)
        conn = self._connect()
        try:
            conn.executescript(_SCHEMA)
            self._migrate(conn)
            if conn.execute("SELECT COUNT(*) AS c FROM state").fetchone()["c"] == 0:
                now = _now()
                conn.execute(
                    "INSERT INTO rosters(version, pods, created_at) VALUES (0, '[]', ?)", (now,))
                conn.execute(
                    "INSERT INTO state(id, target, revision, roster_version, max_round_seen, "
                    "last_complete_round, last_suggestion, reason, updated_at) "
                    "VALUES (1, ?, 0, 0, NULL, NULL, NULL, ?, ?)",
                    (MIN_REPLICAS, "初始状态：目标副本数 1（伸缩编号 0）", now))
            self._recover_publication(conn)
        finally:
            conn.close()

    def _recover_publication(self, conn) -> None:
        """启动时对账共享卷清单：清单已替换但事务未提交（如进程被杀）时补登发布记录。

        这样重启后仍能回答“编号 R 是否已发布”，重试同一编号直接返回结果、不再改写。
        """
        man = self._manifest.read()
        if not man.get("valid") or man.get("revision") is None:
            return
        revision = man["revision"]
        row = conn.execute(
            "SELECT revision FROM publications WHERE revision=?", (revision,)).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO publications(revision, replicas, roster_version, reason, "
                "published_at, sha256) VALUES (?,?,?,?,?,?)",
                (revision, man["replicas"], man.get("roster_version") or 0,
                 man.get("reason") or "启动时从共享卷清单恢复",
                 man.get("published_at") or _now(), man["sha256"]))
        st = conn.execute("SELECT revision FROM state WHERE id=1").fetchone()
        if st is not None and st["revision"] < revision:
            # 编号只增不减，避免重启后复用已发布过的编号
            conn.execute("UPDATE state SET revision=? WHERE id=1", (revision,))

    @staticmethod
    def _migrate(conn) -> None:
        """兼容旧库：补上伸缩编号列与发布记录表，重启后编号不丢。"""
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(state)")}
        if "revision" not in columns:
            conn.execute("ALTER TABLE state ADD COLUMN revision INTEGER NOT NULL DEFAULT 0")
        event_columns = {r["name"] for r in conn.execute("PRAGMA table_info(events)")}
        if "revision" not in event_columns:
            conn.execute("ALTER TABLE events ADD COLUMN revision INTEGER")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS publications ("
            " revision INTEGER PRIMARY KEY, replicas INTEGER NOT NULL,"
            " roster_version INTEGER NOT NULL, reason TEXT NOT NULL,"
            " published_at TEXT NOT NULL, sha256 TEXT NOT NULL)")

    # ---------------------------------------------------------------- 基础

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    @staticmethod
    def _load(conn) -> tuple[sqlite3.Row, list[str]]:
        st = conn.execute("SELECT * FROM state WHERE id=1").fetchone()
        roster = conn.execute(
            "SELECT pods FROM rosters WHERE version=?",
            (st["roster_version"],)).fetchone()
        return st, json.loads(roster["pods"])

    def _apply(self, conn, kind: str, new_target: int,
               version: int, round_no: int, reason: str) -> dict:
        """变更目标副本数并分配新的伸缩编号；目标变更后重置连续低负载累计。"""
        st = conn.execute("SELECT target, revision FROM state WHERE id=1").fetchone()
        old = st["target"]
        if new_target == old:  # 目标未变则不换号
            return {"kind": kind, "old_target": old, "new_target": old,
                    "revision": st["revision"], "reason": reason}
        revision = st["revision"] + 1
        now = _now()
        conn.execute(
            "UPDATE state SET target=?, revision=?, reason=?, updated_at=?, "
            "last_complete_round=NULL, last_suggestion=NULL WHERE id=1",
            (new_target, revision, reason, now))
        conn.execute(
            "INSERT INTO events(ts, kind, old_target, new_target, roster_version, round, "
            "revision, reason) VALUES (?,?,?,?,?,?,?,?)",
            (now, kind, old, new_target, version, round_no, revision, reason))
        return {"kind": kind, "old_target": old, "new_target": new_target,
                "revision": revision, "reason": reason}

    # ------------------------------------------------------------ 名单管理

    def update_roster(self, pods: list[str]) -> dict:
        """值班员更新就绪 Pod 名单。名单变更产生新版号并重新累计。"""
        clean = list(dict.fromkeys(p.strip() for p in pods if p and p.strip()))
        if not clean:
            raise ValueError("pods 不能为空")
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                st, current = self._load(conn)
                if set(clean) == set(current):
                    conn.execute("COMMIT")
                    return {
                        "changed": False,
                        "roster_version": st["roster_version"],
                        "pods": current,
                        "target": st["target"],
                        "message": "名单内容未变化，版号不变，累计保留",
                    }
                new_version = st["roster_version"] + 1
                now = _now()
                conn.execute(
                    "INSERT INTO rosters(version, pods, created_at) VALUES (?,?,?)",
                    (new_version, json.dumps(clean, ensure_ascii=False), now))
                reason = (f"就绪名单更新（版本 {st['roster_version']}→{new_version}，"
                          f"{len(clean)} 个 Pod），连续低负载累计清零")
                conn.execute(
                    "UPDATE state SET roster_version=?, max_round_seen=NULL, "
                    "last_complete_round=NULL, last_suggestion=NULL, reason=?, updated_at=? "
                    "WHERE id=1",
                    (new_version, reason, now))
                conn.execute(
                    "INSERT INTO events(ts, kind, old_target, new_target, roster_version, "
                    "round, revision, reason) VALUES (?,?,?,?,?,?,?,?)",
                    (now, "roster_update", st["target"], st["target"], new_version, None,
                     st["revision"], reason))
                conn.execute("COMMIT")
                return {
                    "changed": True,
                    "roster_version": new_version,
                    "pods": clean,
                    "target": st["target"],
                    "message": reason,
                }
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------ 监控上报

    def submit_report(self, roster_version: int, round_no: int,
                      pod: str, pending: int) -> dict:
        """监控上报某 Pod 一轮的待转数。过期名单/重报/迟到旧轮一律忽略且无副作用。"""
        pod = pod.strip()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                st, pods = self._load(conn)
                target = st["target"]

                def ignored(reason: str) -> dict:
                    conn.execute("COMMIT")  # 未写入任何内容，纯读事务
                    return {
                        "outcome": "ignored",
                        "reason": reason,
                        "target": target,
                        "revision": st["revision"],
                        "roster_version": st["roster_version"],
                        "scaling": None,
                    }

                # 1) 过期名单
                if roster_version != st["roster_version"]:
                    return ignored(
                        f"过期名单版本 {roster_version}（当前版本 {st['roster_version']}），已忽略")
                # 2) 未知 Pod
                if pod not in pods:
                    return ignored(f"Pod '{pod}' 不在当前就绪名单中，已忽略")
                # 3) 迟到的旧轮
                if st["max_round_seen"] is not None and round_no < st["max_round_seen"]:
                    return ignored(
                        f"迟到的旧轮 {round_no}（当前名单已处理到第 {st['max_round_seen']} 轮），已忽略")
                # 4) 重报（SELECT 预检 + UNIQUE 约束兜底，并发下也只有一条生效）
                dup = conn.execute(
                    "SELECT 1 FROM reports WHERE roster_version=? AND round=? AND pod=?",
                    (roster_version, round_no, pod)).fetchone()
                if dup:
                    return ignored(
                        f"重复上报（版本 {roster_version} 第 {round_no} 轮 Pod '{pod}'），已忽略")
                conn.execute(
                    "INSERT INTO reports(roster_version, round, pod, pending, received_at) "
                    "VALUES (?,?,?,?,?)",
                    (roster_version, round_no, pod, pending, _now()))

                # 推进当前名单版本下的最大轮号；更旧的未报齐轮就此放弃
                if st["max_round_seen"] is None or round_no > st["max_round_seen"]:
                    conn.execute("UPDATE state SET max_round_seen=? WHERE id=1", (round_no,))

                # 本轮已知积压
                known = conn.execute(
                    "SELECT COALESCE(SUM(pending),0) AS s FROM reports "
                    "WHERE roster_version=? AND round=?",
                    (roster_version, round_no)).fetchone()["s"]

                scaling = None
                notes = []

                # 漏报扩容：不要求报齐，已知积压超出当前目标容量即扩容
                if known > target * VIDEOS_PER_REPLICA:
                    new_target = _suggest(known)
                    reason = (f"第 {round_no} 轮已知积压 {known} 超出目标 {target} 的容量 "
                              f"{target * VIDEOS_PER_REPLICA}（监控可能漏报，按已知积压提前扩容），"
                              f"扩容至 {new_target}")
                    scaling = self._apply(conn, "scale_up", new_target,
                                          roster_version, round_no, reason)
                    target = new_target

                # 报齐判定
                reported = {r["pod"] for r in conn.execute(
                    "SELECT pod FROM reports WHERE roster_version=? AND round=?",
                    (roster_version, round_no))}
                complete = reported == set(pods)
                if complete:
                    suggestion = _suggest(known)
                    st2 = conn.execute("SELECT * FROM state WHERE id=1").fetchone()
                    cur_target = st2["target"]
                    if suggestion > cur_target:
                        reason = (f"第 {round_no} 轮报齐，总积压 {known} 需要 {suggestion} "
                                  f"个副本，扩容")
                        scaling = self._apply(conn, "scale_up", suggestion,
                                              roster_version, round_no, reason)
                        target = suggestion
                    elif suggestion < cur_target:
                        prev_round = st2["last_complete_round"]
                        prev_sugg = st2["last_suggestion"]
                        ready = len(pods)
                        if (prev_round is not None and prev_round == round_no - 1
                                and prev_sugg is not None and prev_sugg < cur_target
                                and ready == cur_target):
                            new_target = max(suggestion, prev_sugg)
                            reason = (f"第 {prev_round}、{round_no} 轮连续报齐且均建议缩容"
                                      f"（建议 {prev_sugg}、{suggestion}），取两轮较大值，"
                                      f"缩容至 {new_target}")
                            scaling = self._apply(conn, "scale_down", new_target,
                                                  roster_version, round_no, reason)
                            target = new_target
                        else:
                            conn.execute(
                                "UPDATE state SET last_complete_round=?, last_suggestion=? "
                                "WHERE id=1", (round_no, suggestion))
                            gate = ""
                            if ready != cur_target:
                                gate = f"；就绪数 {ready} ≠ 目标 {cur_target}，缩容被禁止"
                            elif prev_round is None or prev_round != round_no - 1:
                                gate = "；尚无连续上一轮，开始重新累计"
                            notes.append(
                                f"第 {round_no} 轮报齐，建议缩容至 {suggestion}，已计入累计{gate}")
                    else:
                        conn.execute(
                            "UPDATE state SET last_complete_round=?, last_suggestion=? "
                            "WHERE id=1", (round_no, suggestion))
                        notes.append(
                            f"第 {round_no} 轮报齐，建议 {suggestion} 与目标一致，不计入低负载累计")

                conn.execute("COMMIT")
                cur = conn.execute(
                    "SELECT target, revision FROM state WHERE id=1").fetchone()
                return {
                    "outcome": "accepted",
                    "reason": "; ".join(notes) if notes else "已受理",
                    "round_complete": complete,
                    "known_backlog": known,
                    "target": cur["target"],
                    "revision": cur["revision"],
                    "roster_version": roster_version,
                    "scaling": scaling,
                }
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ---------------------------------------------------------------- 查询

    def get_target(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods = self._load(conn)
                return {
                    "target": st["target"],
                    "revision": st["revision"],
                    "reason": st["reason"],
                    "updated_at": st["updated_at"],
                    "roster_version": st["roster_version"],
                    "ready_count": len(pods),
                    "capacity": st["target"] * VIDEOS_PER_REPLICA,
                    "published": self._manifest_summary(conn, st["revision"]),
                    "manifest": self._manifest.read(),
                }
            finally:
                conn.close()

    def _manifest_summary(self, conn, revision: int) -> dict | None:
        row = conn.execute(
            "SELECT * FROM publications WHERE revision=?", (revision,)).fetchone()
        return dict(row) if row else None

    def get_roster(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods = self._load(conn)
                return {"roster_version": st["roster_version"], "pods": pods}
            finally:
                conn.close()

    def get_state(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods = self._load(conn)
                active_round = st["max_round_seen"]
                reports = []
                if active_round is not None:
                    reports = [dict(r) for r in conn.execute(
                        "SELECT pod, pending, received_at FROM reports "
                        "WHERE roster_version=? AND round=? ORDER BY pod",
                        (st["roster_version"], active_round))]
                return {
                    "target": st["target"],
                    "reason": st["reason"],
                    "roster_version": st["roster_version"],
                    "ready_pods": pods,
                    "max_round_seen": active_round,
                    "active_round_reports": reports,
                    "low_load_streak": {
                        "last_complete_round": st["last_complete_round"],
                        "last_suggestion": st["last_suggestion"],
                    },
                }
            finally:
                conn.close()

    def get_events(self, limit: int = 50) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,))]
                return {"events": rows}
            finally:
                conn.close()

    # -------------------------------------------------------------- 清单发布

    def publish_target(self, revision: int, fault: str | None = None) -> dict:
        """按伸缩编号发布 Deployment 清单（编号与副本数一并写入共享卷）。

        - 准备清单（写临时文件）期间不持锁，监控仍可上报、目标仍可变；
        - 提交前复核编号仍是当前编号（副本数变回原值也不放行旧编号）；
        - 编号已发布过则直接返回记录，不再改写清单；
        - 替换是原子的：替换前失败时上一份清单仍可读。

        ``fault`` 仅供演练测试注入故障（正常请求为 None）。
        """
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM publications WHERE revision=?", (revision,)).fetchone()
                if row is not None and self._manifest_matches(dict(row)):
                    # 已发布过的编号：重试直接返回记录，不再校验当前性、不再改写清单
                    return self._publication_result(dict(row), status="already_published")
                st = conn.execute("SELECT * FROM state WHERE id=1").fetchone()
                replicas = st["target"]
                roster_version = st["roster_version"]
                reason = st["reason"]
            finally:
                conn.close()

        published_at = _now()
        content = ManifestStore.render(
            revision, replicas, roster_version, reason, published_at)
        sha256 = hashlib.sha256(content.encode("utf-8")).hexdigest()
        tmp = self._manifest.prepare(content, fault)  # 失败则抛 ManifestError，原清单不动

        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM publications WHERE revision=?", (revision,)).fetchone()
                if row is not None and self._manifest_matches(dict(row)):
                    # 并发发布同一编号：另一请求已写入，直接返回、丢弃本次临时文件
                    self._manifest.discard(tmp)
                    conn.execute("COMMIT")
                    return self._publication_result(dict(row), status="already_published")
                # 首次发布（或清单已被外部改动/删除需按编号重写）：准备期间监控可能
                # 已改变目标，即使副本数变回原值，编号也不再是当前编号，必须拒绝
                st = conn.execute("SELECT * FROM state WHERE id=1").fetchone()
                if revision != st["revision"]:
                    self._manifest.discard(tmp)
                    conn.execute("COMMIT")
                    raise StaleRevision(
                        f"伸缩编号 {revision} 已不是当前编号（当前 {st['revision']}，"
                        f"目标 {st['target']}），拒绝发布")
                cur_replicas = st["target"]
                cur_roster = st["roster_version"]
                cur_reason = st["reason"]
                if cur_replicas != replicas or cur_roster != roster_version:
                    # 首次发布准备期间名单可能已更新（不换编号）：
                    # 用当前名单版号/原因重新生成，保证清单与状态一致
                    content = ManifestStore.render(
                        revision, cur_replicas, cur_roster, cur_reason, published_at)
                    sha256 = hashlib.sha256(content.encode("utf-8")).hexdigest()
                    self._manifest.discard(tmp)
                    tmp = self._manifest.prepare(content)
                    replicas, roster_version, reason = cur_replicas, cur_roster, cur_reason
                self._manifest.commit(tmp, fault)  # 原子替换；失败则事务回滚、旧清单保留
                now = _now()
                if row is None:
                    conn.execute(
                        "INSERT INTO publications(revision, replicas, roster_version, reason, "
                        "published_at, sha256) VALUES (?,?,?,?,?,?)",
                        (revision, replicas, roster_version, reason, now, sha256))
                else:  # 清单被外部改动/删除后按原编号重写，更新记录为本次内容
                    conn.execute(
                        "UPDATE publications SET replicas=?, roster_version=?, reason=?, "
                        "published_at=?, sha256=? WHERE revision=?",
                        (replicas, roster_version, reason, now, sha256, revision))
                conn.execute("COMMIT")
                return {
                    "status": "published",
                    "revision": revision,
                    "replicas": replicas,
                    "roster_version": roster_version,
                    "reason": reason,
                    "published_at": now,
                    "sha256": sha256,
                    "path": self._manifest.path,
                }
            except Exception:
                self._manifest.discard(tmp)
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()

    def _manifest_matches(self, publication: dict) -> bool:
        """共享卷清单是否正是该发布记录写入的内容。"""
        man = self._manifest.read()
        return (man.get("revision") == publication["revision"]
                and man.get("sha256") == publication["sha256"])

    @staticmethod
    def _publication_result(row: dict, status: str) -> dict:
        return {
            "status": status,
            "revision": row["revision"],
            "replicas": row["replicas"],
            "roster_version": row["roster_version"],
            "reason": row["reason"],
            "published_at": row["published_at"],
            "sha256": row["sha256"],
        }

    def get_publications(self, limit: int = 50) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM publications ORDER BY revision DESC LIMIT ?", (limit,))]
                return {"publications": rows}
            finally:
                conn.close()

    def get_manifest(self) -> dict:
        """读取共享卷上的清单并与已发布记录 / 当前目标对照。"""
        with self._lock:
            conn = self._connect()
            try:
                st = conn.execute("SELECT * FROM state WHERE id=1").fetchone()
                man = self._manifest.read()
                publication = None
                if man.get("revision") is not None:
                    row = conn.execute(
                        "SELECT * FROM publications WHERE revision=?",
                        (man["revision"],)).fetchone()
                    publication = dict(row) if row else None
                checks = {
                    "revision_is_current": man.get("revision") == st["revision"],
                    "replicas_matches_target": man.get("replicas") == st["target"],
                    "replicas_matches_annotation":
                        man.get("replicas") == man.get("annotation_replicas"),
                    "revision_has_publication": publication is not None,
                    "sha256_matches_publication":
                        publication is not None and publication["sha256"] == man.get("sha256"),
                }
                return {
                    "target": st["target"],
                    "revision": st["revision"],
                    "manifest": man,
                    "publication": publication,
                    "checks": checks,
                }
            finally:
                conn.close()

    # ---------------------------------------------------------------- 维护

    def reset(self) -> dict:
        """清空全部状态回到初始值（演示/测试辅助），同时删除已发布清单。"""
        with self._lock:
            self._manifest.remove()
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM reports")
                conn.execute("DELETE FROM events")
                conn.execute("DELETE FROM rosters")
                conn.execute("DELETE FROM publications")
                now = _now()
                conn.execute(
                    "INSERT INTO rosters(version, pods, created_at) VALUES (0, '[]', ?)", (now,))
                conn.execute(
                    "UPDATE state SET target=?, revision=0, roster_version=0, max_round_seen=NULL, "
                    "last_complete_round=NULL, last_suggestion=NULL, reason=?, updated_at=? "
                    "WHERE id=1",
                    (MIN_REPLICAS, "已重置：目标副本数 1（伸缩编号 0）", now))
                conn.execute("COMMIT")
                return {"reset": True, "target": MIN_REPLICAS, "revision": 0,
                        "roster_version": 0}
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

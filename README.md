# 短视频转码副本伸缩模拟器

FastAPI 模拟 Kubernetes 转码服务的副本伸缩，状态存 SQLite。监控漏报时按已知积压判断扩容；
缩容需连续两轮报齐且均建议缩容。在 `/docs`（Swagger UI）上报、查询，并按**伸缩编号**把
目标副本数发布到共享卷上的演练用 Deployment 清单。

## 规则实现

| 规则 | 实现 |
| --- | --- |
| 每 10 个待转 1 副本，向上取整，至少 1 个 | `app/scaler.py` 中 `_suggest()` |
| 漏报扩容：已知积压 > 目标×10 即扩，不等报齐 | `submit_report()` 内部分积压检查 |
| 缩容：就绪数==目标，且轮号连续两轮报齐、均建议缩容，取两轮建议较大值 | `submit_report()` 报齐分支 |
| 名单或目标变更后重新累计 | 名单更新 / 目标变更时清空连续低负载累计 |
| 过期名单、重报、迟到旧轮（含并发）无副作用 | 全局锁 + `BEGIN IMMEDIATE` 事务；`UNIQUE(version, round, pod)` 兜底；忽略时不写库 |
| 目标每变一次换一个伸缩编号 | `state.revision` 单调 +1；`_apply()` 中仅在目标确实变化时分配 |
| 清单同时带编号与副本数 | `ManifestStore.render()` 写 `transcode-scaler/revision` annotation 与 `spec.replicas` |

## 伸缩编号与清单发布

- **编号**：`state.revision`，初始 0；每次目标副本数变化（扩容/缩容）单调 +1。
  目标不变不换号；目标变回原值也拿不到旧编号（编号只增不减）。
- **共享卷清单**：`SCALER_MANIFEST`（compose 中为 `/data/deployment.yaml`），
  Kubernetes `Deployment`，annotation 记编号、副本数、名单版号、发布原因，`spec.replicas` 记副本数。
- **发布**：`POST /publish {revision}`。
  1. 先写同目录临时文件并 fsync —— 这一步**不持锁**，监控仍可上报并改变目标，旧清单不受影响；
  2. 提交前在写事务内复核编号仍是当前编号，否则 409 拒绝（副本数变回原值也拒绝）；
  3. `os.replace` 原子替换 + fsync 目录；替换前任何失败都保留上一份清单（不留下临时文件、不写发布记录）；
  4. 发布记录写入 SQLite `publications`（编号主键）。
- **重试幂等**：编号一旦有发布记录且共享卷清单正是该次写入的内容，重试直接返回
  `status=already_published` 和当时的编号/副本数，清单不被重写（即使之后目标又变了、
  该编号已不是当前编号）。若清单被外部改动或删除，重试会按该编号重写清单并更新记录；
  若此时该编号已不是当前编号，则 409 拒绝。
- **中断恢复**：若清单已替换、事务未提交时进程退出，启动时会用共享卷清单对账，
  补登发布记录并把 `state.revision` 抬到不低于清单编号，因此重启后仍查得到已发布编号，
  重试同一编号直接返回结果。

## 接口（详见 /docs）

- `POST /roster` — 值班员更新就绪 Pod 名单（内容变化才升版号并清零累计）
- `POST /reports` — 监控上报 `{roster_version, round, pod, pending}`；过期/重报/迟到返回 `outcome=ignored`
- `GET /target` — 目标副本数、伸缩编号、最近一次调整原因，以及当前编号的发布记录与清单快照
- `POST /publish` — 按伸缩编号发布 Deployment 清单到共享卷
- `GET /manifest` — 读取共享卷清单并与当前目标/发布记录对照（`checks` 五项）
- `GET /manifest/raw` — 清单原文（YAML）
- `GET /publications` — 已发布的编号记录
- `GET /state /events /roster` — 累计状态、伸缩/名单历史（事件带 `revision`）、当前名单
- `POST /admin/reset`（演示/测试辅助，同时删除清单）

## 启动

```bash
docker compose up --build   # 然后访问 http://localhost:8000/docs
```

本地开发：`pip install -r requirements.txt && uvicorn app.main:app --reload`
（`SCALER_DB` 默认 `./scaler.db`，`SCALER_MANIFEST` 默认 `./deployment.yaml`，
compose 中分别为 `/data/scaler.db` 与 `/data/deployment.yaml`，同一个卷持久化）


测试（均只用标准库）：

```bash
python3 tests/scenario_test.py [base_url]   # 伸缩规则端到端，33 项断言，需先起服务
python3 tests/publish_test.py               # 编号/发布专项，52 项断言，自行起停 uvicorn
```

## 改动清单

- `app/scaler.py` — 伸缩状态机 + 伸缩编号 + SQLite 持久化（rosters / reports / state / events / publications）
- `app/manifest.py` — Deployment 清单生成、临时文件 + 原子替换、读取与校验、启动对账
- `app/main.py` — FastAPI 路由与入参校验
- `tests/scenario_test.py` — 伸缩规则端到端场景测试
- `tests/publish_test.py` — 编号、发布、失败/中断/重试专项测试（自行起停服务）
- `Dockerfile`、`docker-compose.yml`、`.dockerignore`、`requirements.txt` — 容器化交付
- `README.md` — 本文件

## 实测结果

`scenario_test.py`（本地 uvicorn + SQLite，33 项断言全部通过）：

1. **漏报扩容**：3 Pod 名单、目标 1；第 1 轮仅 p1 报 25（p2/p3 漏报）→ 立即扩到 3；p2 补报 30 → 已知积压 55 > 容量 30 → 扩到 6；p3 报 0 报齐后建议 6 与目标一致，不再变。事件流记录 2 次扩容及原因，两次分别为编号 1、2。
2. **换 Pod 后迟报**：名单升版后，旧版号上报、迟到的旧轮（2 < 已处理到 5）、重报、名单外 Pod 全部 `ignored`；16 路并发重报仅 1 条受理、8 路并发过期名单全部忽略；全程目标与低负载累计不变，无伸缩事件。
3. **连续低负载**：单轮低负载不缩容；连续两轮报齐且建议缩容才缩（2→1）；两轮建议 3、2 时取较大值缩到 3（5→3）。
4. **附加**：就绪数≠目标时连续低负载也不缩容；换名单后累计清零，需重新连续两轮才缩容。

`publish_test.py`（脚本自行起停 uvicorn，52 项断言全部通过）：

| 场景 | 结果 |
| --- | --- |
| A 编号分配 | 初始 0；1→3 得编号 1；目标不变不换号；重复名单不换号；事件流带编号 |
| B 按编号发布 | 清单 kind/编号 annotation/副本数 annotation/`spec.replicas` 均正确，五项对照全通过，`/manifest/raw` 原文正确 |
| C 重试已发布编号 | 返回 `already_published`，清单 sha256 与 mtime 均未变 |
| D 旧编号迟到 | 目标 3→1→3 后，未发布过的编号 1（副本数与当前目标同为 3）仍被 409 拒绝，无发布记录；已发布的编号 3 在目标再次变化后重试仍返回 `already_published` 且不改写清单 |
| E 替换前写入失败 | 返回 500；上一份清单 sha256 不变、仍可读；无临时文件残留、无发布记录；故障解除后同编号可正常发布 |
| F 准备期间改目标 | 发布停顿在准备阶段时上报仍被受理（3→4→6，编号 3）；提交前复核把编号 2 拒为 409，旧清单未动；改按编号 3 发布成功 |
| G 替换后崩溃重启 | 进程以退出码 99 退出；重启后 `publications` 含编号 2 且与共享卷清单一致；重试同一编号返回 `already_published` 且不改写清单 |

另做进程内与磁盘检查：8 路并发发布同一编号只有一次真实写入、其余返回 `already_published`；
v1 旧库（无 `revision` 列、无 `publications` 表）可自动迁移并继续伸缩、发布；
清单被外部删除后重试已发布编号会按原编号重写（编号过期则 409）。
Base 场景与专项场景测试期间服务日志无 error/warning，`/docs`、`/openapi.json` 正常。

## 余项

- 本沙箱无 Docker，`Dockerfile`/`docker-compose.yml` 未实际构建，仅通过 YAML 解析校验；建议在有 Docker 的环境跑一次 `docker compose up --build` 冒烟。
- 故障注入（`POST /publish` 的 `fault` 字段与 `SCALER_TEST_MODE=1`、`SCALER_TEST_SLOW_PREPARE_MS`）仅用于演练/测试；非测试模式下会忽略 `fault` 并返回 422。`fail_before_replace` 在准备之后、替换之前失败，模拟写盘失败；`crash_after_replace` 用 `os._exit` 模拟替换后进程立刻退出。
- 发布与伸缩共用一把进程内锁；多副本部署时清单发布不是跨进程互斥的（SQLite `publications` 主键可防重复记录，但两次并发替换仍可能互相覆盖），本次未做。
- “重启后仍能查到编号”依赖数据库卷与清单卷同时持久化（compose 中为同一个 `scaler-data` 卷）；若只丢数据库，清单可恢复发布记录，但更早的编号记录会丢失。
- 扩容只按“当前轮已知积压”触发，不跨轮累计积压；如需按多轮未消化积压扩容需另加规则。
- 名单更新按内容集合判等（忽略顺序），重复提交相同名单不升版号、不清累计。
- 上报要求 `round >= 1`、`pending >= 0`；更旧的未报齐轮在新轮到达后即放弃，不再补算。
- 单进程 + 全局锁足以支撑本模拟场景；若要多副本部署需把锁下沉到数据库（如 `BEGIN IMMEDIATE` 已做，但跨进程未实测）。

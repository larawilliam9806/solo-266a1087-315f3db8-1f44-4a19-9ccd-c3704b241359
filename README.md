# Kubernetes 有状态 Pod 供盘演练 API（FastAPI + Docker Compose）

一个用 FastAPI 实现的**有状态 Pod 供盘演练服务**：内置两个带容量上限的可用区
（`az-a` / `az-b`），用内存假云盘后端模拟 Kubernetes 供给 PVC 时的异步建盘/删卷。
重点演练题目要求的故障语义：

> 供盘等待超时后，旧区的盘**仍可能迟到建成**；超时可换到另一个有余量的可运行区；
> 换区后只绑定新尝试建成的卷并返回卷号与部署区；旧尝试迟到建成的卷必须删除，
> **确认未建成或删除成功后才归还旧区容量**；建盘/删卷期间同区有余量仍可受理，
> 并发不得超配。

并覆盖 **StatefulSet 临时缩容后的原卷接管**语义：

> 结束已绑定演练时可指定 `retain_seconds` 保留秒数并查到 `retain_until` 截止时间，
> 保留期间云盘仍占原区容量；发起新演练时凭旧演练编号 `inherit_from_drill` 申领原卷，
> 仅当 **PVC 大小相同、新 Pod 的可运行区包含原区、且在截止前**才可绑定；
> 并发申领只成功一次并沿用卷号与原容量占用；失败给出明确原因且不另开空盘；
> 未领走的卷到期后自动走现有删卷流程，确认删除后才归还容量；
> 一笔删卷等回执不阻塞其他到期卷删除；被接管卷不会被旧清理任务删掉，
> 新演练仍可用原 `DELETE /drills/{id}` 接口删卷。

服务自带 `/control` 控制面，可以用 API 请求**手动决定每一次本地建盘、删卷的结果**
（建成 / 失败 / 迟到建成 / 删除失败重试 / 删除成功），并附
`scripts/demo.sh`（换区 + 旧卷迟到清理）与 `scripts/reclaim-demo.sh`
（原卷接管 + 截止回收 + 并发申领 + 删卷失败）两个引导演示，以及
`scripts/selftest.py` 端到端自测（**115 项断言**）。

---

## 1. 快速开始（Docker Compose，推荐）

```bash
docker compose up --build        # 构建并启动，监听 http://127.0.0.1:8000
curl -s http://127.0.0.1:8000/healthz
# {"status":"ok","service":"disk-provision-drill","version":"1.0.0"}

# 交互式 API 文档： http://127.0.0.1:8000/docs
# 引导式 curl 演示（自动跑完“换区 + 旧卷迟到 + 删除”全流程）：
bash scripts/demo.sh
# 原卷保留/接管 + 截止回收 + 并发申领 + 删卷失败演示（约 30s，含真实等待截止）：
bash scripts/reclaim-demo.sh
```

Compose 为演示设置了两个各 **20 GiB** 的可用区、默认建盘超时 2s、删卷重试间隔 1s
（见 `docker-compose.yml` 的环境变量；可用 `DRILL_PORT=8010 docker compose up` 改端口）。

没有 Docker 时也可以直接用 Python 运行（已在 Python 3.11 + FastAPI 0.165 验证）：

```bash
python3 -m pip install -r requirements.txt
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 \
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

一键自测（会自己拉起一个 30 GiB 双区的临时 uvicorn，结束后自动关闭；
共 115 项断言，含原卷接管/截止回收 Phase 7–8）：

```bash
python3 scripts/selftest.py --spawn
# 或对已运行的 Compose 栈跑同一套断言：
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
```

> `scripts/selftest.py` 只用 Python 标准库发 HTTP；`--spawn` 模式需要运行它的
> Python 能 `import uvicorn`（即装过 `requirements.txt` 的解释器）。

---

## 2. 核心模型与容量不变量

### 2.1 资源

- **可用区 Zone**：`{zone, capacity_gib, held_gib, free_gib, occupancy[]}`，容量来自
  `ZONE_CAPACITIES`。`held_gib` 是该区所有“仍占容量的尝试”的大小之和。
- **演练 Drill**：一次“给有状态 Pod 供盘”的请求，对应 `statefulset/<name>` 与
  `pvc/<name>`；包含有序的可运行区列表、PVC 大小、建盘超时、若干 **Attempt**。
- **尝试 Attempt**：在某个区发起的一次建盘，状态机：

  ```
  creating ──建盘成功──▶ bound（drill 绑定此卷，容量继续由该卷占用）
      │
      ├──建盘失败(confirmed)──▶ create_failed（立即归还该区容量）
      │
      └──等待超时──▶ timed_out（不归还容量！后台 watcher 继续跟踪云操作）
                       │
                       ├──云操作最终 failed ──▶ create_failed（确认未建成，归还容量）
                       └──云操作最终 created（迟到）──▶ late_created
                                └──自动发起删卷 ──▶ deleting
                                         ├──删除失败 ──▶ 重试新 delete op（容量仍占用）
                                         └──删除成功 ──▶ cleaned（归还该区容量）
  ```

- **云操作 / 卷**：`CreateOperation`（`cop-...`，pending/created/failed）、
  `DeleteOperation`（`dop-...`，pending/deleted/failed）、`Volume`（`vol-...`，
  available/deleting/deleted，带 `reclaim_count` / `last_owner_drill_id` 审计字段）。
- **保留记录 Retention**：对已 `bound` 的演练调用
  `DELETE /api/v1/drills/{id}?retain_seconds=N` 后，Drill 进入 `retained`，
  并携带 `retention`：`{retain_seconds, retained_at, retain_until,
  retain_until_iso, remaining_seconds, state, volume_id, zone, size_gib,
  claimed_by_drill_id, claimed_at, ...}`。状态机：

  ```
  bound --DELETE ?retain_seconds=N--> retained / retention=active
      │                                    │
      │                                    ├── 截止前被新演练申领(原子) --> retention=claimed
      │                                    │     （旧 expiry watcher 取消；容量占用载体平移到新 Attempt）
      │                                    └── 到达 retain_until(未领走) --> retention=deleting
      │                                          └── 复用现有 delete_volume_with_retry：
      │                                               删除失败 -> 新 dop 重试（容量仍占用）
      │                                               删除成功 --> drill=deleted, retention=deleted, 归还容量
      └── DELETE（不带 retain）--> deleting --> deleted（原有链路不变）
  ```

  保留窗口内**不产生任何云操作**，原绑定 Attempt 继续 `capacity_held=True`，
  所以云盘仍占原区容量；`GET /api/v1/retentions` 可按截止时间列出全部保留记录。

### 2.2 容量记账不变量（`app/store.py`）

```
zone.held_gib == Σ size(attempt where attempt.capacity_held == True)
```

- 提交 POST 的**同一把 asyncio 锁内**完成“选区 → 校验 `held + size ≤ capacity`
  → `held += size` → 登记 Attempt → 向假云发起 create op”，因此**并发受理不会超配**；
  装不下的请求同步得到 `409 NO_CAPACITY`（响应里带各区剩余）。
- 建盘等待期间容量已占用；超时换区时**旧区预留不释放**（结果未知，可能迟到建成）。
- 一次 Attempt 的容量**恰好释放一次**，且只发生在：
  1. create op 被确认为 `failed`（确认没建成）；或
  2. 迟到卷 / 已绑定卷的 delete op 被确认为 `deleted`。
- 成功 bind 不搬动台账：该 Attempt 的预留直接成为已绑定 PVC 的占用。
- 删卷失败会用**新的 delete op 重试**，重试期间容量始终不归还。
- **原卷接管是占用载体平移而非新增预留**：申领成功时 `zone.held_gib` 不变
  （同一卷、同一区、同一大小），源 Attempt 的 `capacity_held` 置 false、状态
  `reclaimed`，新演练的唯一 Attempt（`reason=reclaim_inherited_volume`、
  `create_op_id=null`、`volume_id=原卷号`）成为新的占用载体；因此
  `held_gib == Σ held attempts` 在接管前后都成立，`/zones` 的 occupancy
  明细从旧演练切换到新演练。申领校验与提交在**同一把 asyncio 锁**内原子完成，
  并发申领只有一个能把 retention 从 `active` 改成 `claimed`。

### 2.3 换区与“只绑新卷”（`app/provisioner.py`）

每个 Drill 一个 supervisor 后台任务：

1. 对当前 Attempt 的 create 事件做 `wait_for(timeout)`；
2. `created` → 用**该 op 返回的那个 volume_id** 调 `bind()`，写入
   `bound_volume_id` / `bound_zone` 后结束；
3. `failed` → 释放本 Attempt 容量，在**下一个尚未尝试且有余量**的可运行区起新 Attempt；
4. `timeout` → 置 `timed_out`，**为旧 Attempt 单独 arm 一个永不超时的
   `watch_superseded_attempt`**，然后立即在另一个有余量的区起新 Attempt；
5. 若所有提交的区都已尝试完仍未成功，Drill 置 `failed`（旧尝试的后台清理继续，
   容量按规则归还）；若还有未尝试区但当前没容量，则进入 `waiting_capacity` 轮询等待。

旧 Attempt 的 watcher 等到云操作终态：失败则释放旧区容量；成功（迟到卷）则自动
`DeleteVolume`（带失败重试），删除确认后才把旧 Attempt 置 `cleaned` 并归还旧区容量。

---

## 3. HTTP API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| GET | `/` | 服务索引 |
| GET | `/docs` | Swagger / OpenAPI 交互文档（15 条路径） |
| GET | `/api/v1/zones` | 两区容量台账 + 占用明细 |
| POST | `/api/v1/drills` | 提交供盘演练 `{name?, zones[], size_gib, create_timeout_seconds?}` → `201`；带 `inherit_from_drill=<旧演练编号>` 时改为**原子申领该旧演练保留的原卷**（成功即 `bound`，沿用卷号） |
| GET | `/api/v1/drills` | 全部演练（含 attempts/history/retention） |
| GET | `/api/v1/drills/{id}` | 单个演练完整状态（含 `retention` 截止时间与剩余秒数） |
| GET | `/api/v1/retentions` | 全部保留记录，按 `retain_until` 升序 |
| DELETE | `/api/v1/drills/{id}` | 删除已绑定卷（异步删卷，结果受 control 控制）；带 `?retain_seconds=N`（或 JSON 体 `{"retain_seconds": N}`，1–86400 且 ≤ `RETENTION_MAX_SECONDS`）时改为**保留原卷 N 秒**，演练进入 `retained` 并返回截止时间 |
| GET | `/api/v1/volumes` | 假云全部卷（含 `reclaim_count` / `last_owner_drill_id`） |
| GET/PUT | `/control/policy` | 新操作的自动策略 `manual/success/failure` + 延迟 |
| GET | `/control/create-ops` | 建盘操作列表（可 `?status=pending`） |
| GET | `/control/delete-ops` | 删卷操作列表 |
| POST | `/control/create-ops/{op_id}/resolve` | **控制建盘结果** `{outcome:"created"|"failed", error?}` |
| POST | `/control/delete-ops/{op_id}/resolve` | **控制删卷结果** `{outcome:"deleted"|"failed", error?}` |
| POST | `/control/scenarios/late-switch` | 一键脚本化“换区+旧卷迟到”场景 |
| POST | `/control/reset` | 清空全部演练/操作/卷与台账（演示可重复） |
| GET | `/control/snapshot` | 全量调试快照 |

错误统一为 `{"error":{"code","message","details"}}`：`400 INVALID_REQUEST`、
`404 DRILL_NOT_FOUND / *_OP_NOT_FOUND`、`409 NO_CAPACITY / OP_ALREADY_RESOLVED /
DRILL_NOT_BOUND / DRILL_STATE_CONFLICT`、`422` 参数校验。原卷接管/保留新增的
业务错误码（均带 `details` 说明原因，且失败前不做任何状态变更或建盘）：

| HTTP | code | 触发条件 | 关键 details |
| --- | --- | --- | --- |
| 404 | `DRILL_NOT_FOUND` | `inherit_from_drill` 指向不存在的演练 | `source_drill_id` |
| 409 | `RETENTION_NOT_ACTIVE` | 旧演练从未保留（如普通 `bound` 演练）或保留已不可申领 | `source_status` / `retention_state` |
| 409 | `VOLUME_ALREADY_CLAIMED` | 该保留卷已被某个新演练申领（含并发败方与重复申领） | `claimed_by_drill_id` / `volume_id` |
| 409 | `RETENTION_EXPIRED` | `now >= retain_until`，或到期清理已把 retention 置为 `deleting/deleted` | `retain_until` / `retain_until_iso` / `retention_state` |
| 409 | `RECLAIM_SIZE_MISMATCH` | 新请求 `size_gib` 与原卷大小不同（必须相同，不另开空盘） | `requested_size_gib` / `original_size_gib` |
| 409 | `RECLAIM_ZONE_NOT_ALLOWED` | 新演练 `zones` 不含原卷所在 `bound_zone`（Pod 不能在原区运行） | `original_zone` / `allowed_zones` |
| 409 | `RETENTION_STATE_CONFLICT` | 对已删除/删除中/已保留的演练再次带 `retain_seconds` 结束 | — |

---

## 4. API 请求演示：手动控制建盘与删卷结果

下面是 `scripts/demo.sh` 的等价手写 curl 序列（Compose 默认端口 8000，
区容量 20 GiB；`jq` 仅用于取 ID，也可直接从响应里复制）。

### 4.1 准备：重置 + 看容量

```bash
B=http://127.0.0.1:8000
curl -X POST $B/control/reset
curl -s $B/api/v1/zones | jq '.zones[] | {zone,capacity_gib,held_gib,free_gib}'
# az-a / az-b: capacity 20, held 0, free 20
```

### 4.2 提交演练：Pod 可运行区 [az-a, az-b]，PVC 10Gi，超时 5s

```bash
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"demo-late-switch","zones":["az-a","az-b"],
       "size_gib":10,"create_timeout_seconds":5}' > /tmp/d.json

DID=$(jq -r '.drill.drill_id' /tmp/d.json)
OPA=$(jq -r '.drill.attempts[0].create_op_id' /tmp/d.json)
# 第一个 Attempt 已在 az-a 登记建盘操作 cop-...，且 az-a 立刻 held=10
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# {"zone":"az-a","held_gib":10} {"zone":"az-b","held_gib":0}
```

### 4.3 不解决第一个建盘操作，等 5s 超时 → 自动换到 az-b

```bash
# 轮询直到出现第二个 attempt（约 5s）
until [ "$(curl -s $B/api/v1/drills/$DID | jq '.drill.attempts | length')" = "2" ]; do
  sleep 0.2; done
curl -s $B/api/v1/drills/$DID | jq '.drill.attempts[] | {seq,zone,state,reason,create_op_id}'
# seq1 az-a timed_out reason=initial        create_op_id=$OPA（容量仍 held=10）
# seq2 az-b creating  reason=create_timeout create_op_id=OPB
OPB=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[1].create_op_id')
```

### 4.4 控制“新尝试”建盘结果为建成 → 只绑定新卷，返回卷号与部署区

```bash
curl -X POST $B/control/create-ops/$OPB/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → operation.status=created, operation.volume_id=vol-<new>（位于 az-b）

until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.status')" = bound ]; do sleep 0.1; done
curl -s $B/api/v1/drills/$DID | jq '.drill | {status,bound_volume_id,bound_zone}'
# { "status": "bound", "bound_volume_id": "vol-xxxx", "bound_zone": "az-b" }

curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# az-a held=10（旧结果未知，不归还）；az-b held=10（新卷已绑定）
```

### 4.5 控制“旧尝试”建盘**迟到建成** → 服务自动删旧卷

```bash
curl -X POST $B/control/create-ops/$OPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → 旧 op 此刻才 created，并产生 vol-<old>（az-a）；后台 watcher 自动发起删卷

# 等自动删卷操作出现
until [ -n "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')" ]; do
  sleep 0.05; done
DOPA=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')

# 控制删卷结果为删除成功
curl -X POST $B/control/delete-ops/$DOPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"deleted"}'

# 旧 Attempt cleaned 后，旧区容量才归还
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].state')" = cleaned ]; do
  sleep 0.1; done
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib,free_gib}'
# az-a held=0 free=20  ✅ 旧区容量在删除确认后归还
# az-b held=10 free=10 ✅ 新绑定卷继续占用

curl -s $B/api/v1/volumes | jq -c '.volumes[] | {volume_id,zone,state}'
# vol-<old> az-a state=deleted；vol-<new> az-b state=available
```

演练的完整时间线可在 `GET /api/v1/drills/{id}` 的 `history` 中按序看到：
`submitted → create_wait_timeout → failover_started → bound →
late_volume_detected → delete_started →
late_volume_deleted_capacity_released → old_attempt_cleaned`。

### 4.6 控制建盘失败 / 删卷失败与重试

```bash
# 建盘直接失败：supervisor 确认“未建成”，立即释放该区并换区
curl -X POST $B/control/create-ops/cop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"disk backend 500"}'

# 删卷先失败：watcher 记录失败，按 DELETE_RETRY_DELAY_SECONDS 用新 dop 重试
curl -X POST $B/control/delete-ops/dop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"DeleteVolume 500"}'
# 随后 GET /api/v1/drills/{id} 可见 attempts[].delete_failures 增加、
# delete_op_ids 出现新的 dop；再把新 dop resolve 成 deleted 即可归还容量。
```

### 4.7 不想手动一步步控制？两个一键方式

```bash
# A. 脚本化完整“换区 + 旧卷迟到 + 自动删”时序（服务端按延迟自动 resolve）
curl -X POST $B/control/scenarios/late-switch -H 'Content-Type: application/json' \
  -d '{"size_gib":10,"create_timeout_seconds":1.0,
       "late_success_delay_seconds":2.2,"delete_delay_seconds":0.1}'

# B. 把“新操作”策略改成自动成功（对之后新建的 op 生效）
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"success","create_delay_seconds":0.2,
       "delete_mode":"success","delete_delay_seconds":0.1}'
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"manual","delete_mode":"manual"}'   # 恢复手动控制
```

### 4.8 原卷保留与接管（StatefulSet 缩容 → 替代 Pod 接回原卷）

完整可执行脚本：`bash scripts/reclaim-demo.sh`（约 30s，会真实等待截止时刻并
自带断言，退出码非 0 即失败）。下面是等价的手写 curl 序列（Compose 默认
20Gi/区，PVC 10Gi；`jq` 仅用于取 ID）。

#### 4.8.1 原演练绑定原卷，然后“缩容但保留卷 8 秒”

```bash
B=http://127.0.0.1:8000
curl -X POST $B/control/reset
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"reclaim-web","zones":["az-a","az-b"],"size_gib":10,
       "create_timeout_seconds":30}' > /tmp/r1.json
D1=$(jq -r '.drill.drill_id' /tmp/r1.json)
OPA=$(jq -r '.drill.attempts[0].create_op_id' /tmp/r1.json)
curl -X POST $B/control/create-ops/$OPA/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"created"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$D1 | jq -r '.drill.status')" = bound ]; do sleep 0.1; done
V1=$(curl -s $B/api/v1/drills/$D1 | jq -r '.drill.bound_volume_id')
# V1 位于 az-a，az-a held=10

# 结束已绑定演练，指定保留 8 秒（query 或 JSON 体二选一）：
curl -X DELETE "$B/api/v1/drills/$D1?retain_seconds=8" > /tmp/ret.json
jq '.drill | {status, retention}' /tmp/ret.json
# status="retained"
# retention.state="active", retention.volume_id=V1, retention.zone="az-a"
# retention.retain_until=<epoch>, retention.retain_until_iso="...Z"
# retention.remaining_seconds≈8
curl -s $B/api/v1/retentions | jq '.retentions[] | {drill_id,state,retain_until_iso,remaining_seconds}'
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# az-a held=10 —— 保留期间云盘仍占原区容量；卷状态仍 available，无删卷 op
```

`retain_seconds` 也可以放在 DELETE 的 JSON 体里：
`curl -X DELETE $B/api/v1/drills/$D1 -H 'Content-Type: application/json' -d '{"retain_seconds":8}'`。

#### 4.8.2 截止前凭旧演练编号申领：三种失败原因 + 一次成功接管

```bash
# 大小不同 -> 409 RECLAIM_SIZE_MISMATCH（服务不建空盘）
curl -s -w '\n%{http_code}\n' -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d "{\"name\":\"bad-size\",\"inherit_from_drill\":\"$D1\",\"zones\":[\"az-a\"],\"size_gib\":5}"
# 原区不在新 Pod 可运行区 -> 409 RECLAIM_ZONE_NOT_ALLOWED
curl -s -w '\n%{http_code}\n' -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d "{\"name\":\"bad-zone\",\"inherit_from_drill\":\"$D1\",\"zones\":[\"az-b\"],\"size_gib\":10}"
# 旧编号不存在 -> 404 DRILL_NOT_FOUND
curl -s -w '\n%{http_code}\n' -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"missing","inherit_from_drill":"drill-nope","zones":["az-a"],"size_gib":10}'

# 同大小、zones 含原区 az-a、且仍在截止前 -> 201，直接 bound 到同一个卷号
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d "{\"name\":\"reclaim-web-replacement\",\"inherit_from_drill\":\"$D1\",
       \"zones\":[\"az-a\",\"az-b\"],\"size_gib\":10}" > /tmp/r2.json
D2=$(jq -r '.drill.drill_id' /tmp/r2.json)
jq '.drill | {status,bound_volume_id,bound_zone}' /tmp/r2.json
# { "status":"bound", "bound_volume_id":"<V1 同一个 vol-...>", "bound_zone":"az-a" }
jq '.reclaim' /tmp/r2.json
# {source_drill_id:D1, volume_id:V1, reused_existing_volume:true, ...}
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# az-a held 仍为 10（容量占用平移，不重复计）；occupancy 里的 drill_id 变成 D2
curl -s $B/api/v1/drills/$D1 | jq '.drill.retention | {state,claimed_by_drill_id}'
# { "state":"claimed", "claimed_by_drill_id": D2 }
```

并发申领同一保留卷时，两个 POST 在服务端同一把锁内串行完成 check-and-claim，
**恰好一个 201**，另一个得到 `409 VOLUME_ALREADY_CLAIMED`（响应带
`claimed_by_drill_id`）。`scripts/reclaim-demo.sh` Act 6 用两个后台 curl 实测，
`scripts/selftest.py` Phase 7 用线程池实测。

#### 4.8.3 旧清理任务不会误删接管卷；新演练用原接口删卷

申领成功时旧演练的到期 watcher 被取消，且到期转换在锁内复查 retention 状态
（`claimed` 即放弃删除）。可以等到旧 `retain_until` 之后再核对：

```bash
# 等到旧截止时间 +1.5s（演示脚本用 python 计算等待秒数）
sleep 10   # 本例 retain=8，申领在 1s 内完成
curl -s $B/api/v1/drills/$D1 | jq '.drill.attempts[0] | {state,delete_op_ids}'
# { "state":"reclaimed", "delete_op_ids": [] } —— 旧任务没有发起任何删卷
curl -s $B/api/v1/volumes | jq -c '.volumes[] | select(.volume_id=="'$V1'") | {state,reclaim_count,last_owner_drill_id}'
# state=available, reclaim_count=1, last_owner_drill_id=D2

# 新演练 D2 仍走原来的 DELETE 接口删除它接管的卷：
curl -X DELETE $B/api/v1/drills/$D2 > /tmp/d2del.json
DOP2=$(jq -r '.drill.attempts[0].delete_op_ids[-1]' /tmp/d2del.json)
curl -X POST $B/control/delete-ops/$DOP2/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"deleted"}'
until [ "$(curl -s $B/api/v1/drills/$D2 | jq -r '.drill.status')" = deleted ]; do sleep 0.1; done
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'   # az-a held=0
```

#### 4.8.4 未领走的卷到期自动回收（含截止后申领失败、删卷失败重试）

```bash
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"reclaim-expiring","zones":["az-a"],"size_gib":10,
       "create_timeout_seconds":30}' > /tmp/r3.json
D3=$(jq -r '.drill.drill_id' /tmp/r3.json)
OP3=$(jq -r '.drill.attempts[0].create_op_id' /tmp/r3.json)
curl -X POST $B/control/create-ops/$OP3/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"created"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.status')" = bound ]; do sleep 0.1; done
curl -X DELETE "$B/api/v1/drills/$D3?retain_seconds=4" >/dev/null
# 等到自动删卷 op 出现（到期 watcher 复用现有 delete 流程）：
until [ -n "$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.attempts[0].delete_op_ids[-1]')" ]; do sleep 0.05; done
DOP3=$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.attempts[0].delete_op_ids[-1]')
sleep 4   # 越过截止
# 截止后即使参数完全合法也被拒：
curl -s -w '\n%{http_code}\n' -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d "{\"name\":\"late\",\"inherit_from_drill\":\"$D3\",\"zones\":[\"az-a\"],\"size_gib\":10}"
# → 409 RETENTION_EXPIRED，details 带 retain_until_iso / retention_state

# 控制这笔自动删卷第一次失败 -> 服务按 DELETE_RETRY_DELAY_SECONDS 用新 dop 重试：
curl -X POST $B/control/delete-ops/$DOP3/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"failed","error":"DeleteVolume 500"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.attempts[0].delete_op_ids | length')" -ge 2 ]; do sleep 0.1; done
DOP3B=$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.attempts[0].delete_op_ids[-1]')
curl -X POST $B/control/delete-ops/$DOP3B/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"deleted"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$D3 | jq -r '.drill.status')" = deleted ]; do sleep 0.1; done
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'   # az-a held=0（删除确认后才归还）
```

**互不阻塞的到期删除**：每个保留演练有独立的到期 watcher 与删卷 op；一笔删卷
停在 `pending` 等 control 回执时，其他到期卷照常发起自己的删除。`reclaim-demo.sh`
Act 7 与 selftest Phase 8c 用错峰 1s/3s 的两个保留演练实测：两笔 dop 同时
`pending`，先 resolve 第一笔只归还第一份容量，第二笔仍可随后 resolve。

---

## 5. 并发与容量超配的验证方式

`scripts/selftest.py` Phase 1 并发向仅含 `az-a`（cap 30 / 20）的区同时提交
`cap/size + 2` 个 10GiB 请求：

- 恰好 `cap/size` 个返回 `201`（30GiB→3 个，20GiB→2 个），其余全部 `409 NO_CAPACITY`；
- 提交结束后 `held_gib == capacity_gib`，没有任何超配；
- 被受理的请求其建盘操作都还 pending——证明“建盘等待期间已占容量且同区并发受理
  不超配”。Phase 3 还验证删卷 pending 期间同区新申请被受理、删卷失败重试期间容量
  不释放、删除确认后才释放。

原卷接管的并发在 **Phase 7** 验证：对同一个 `retained` 演练用线程池同时发起两个
`inherit_from_drill` 申领，恰好一个 `201`（赢家 `bound_volume_id` 等于原卷号、
无 create op），另一个 `409 VOLUME_ALREADY_CLAIMED`；结束后 `held_gib` 仍是一份
`size` 且 occupancy 只归属赢家。**Phase 8** 进一步验证截止前短窗口申领成功并在
越过旧截止后确认旧 watcher 未删卷、截止后申领 `409 RETENTION_EXPIRED`、到期自动
删卷失败→重试→成功归还容量，以及错峰到期的两笔删卷互不阻塞。

---

## 6. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ZONE_CAPACITIES` | `{"az-a": 100, "az-b": 100}` | 两区容量（GiB），JSON 对象或 `az-a:20,az-b:20` |
| `CREATE_TIMEOUT_SECONDS` | `2` | 建盘等待默认超时；请求体 `create_timeout_seconds` 可覆盖（0.2–300） |
| `DELETE_RETRY_DELAY_SECONDS` | `1` | 删卷失败后重试间隔 |
| `WAIT_POLL_SECONDS` | `0.5` | 无候选区时等待容量释放的轮询间隔 |
| `RETENTION_MAX_SECONDS` | `86400` | `retain_seconds` 上限（秒）；Compose 设为 `3600`，请求/查询参数自身限制 1–86400 |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | uvicorn 监听 |

---

## 7. 与真实 Kubernetes 的对应关系

本服务是**演练/模拟器**：不连接真实集群或云账号。`examples/k8s-statefulset.yaml`
给出了该 API 对应的真实对象形态——`StatefulSet` + `volumeClaimTemplates`（10Gi）+
`WaitForFirstConsumer` 的 `StorageClass`（`zones: az-a,az-b`）+ 区拓扑约束，
并显式设置 `persistentVolumeClaimRetentionPolicy: whenScaled: Retain /
whenDeleted: Retain`，对应题目“StatefulSet 临时缩容后替代 Pod 接回原卷”：
缩容保留 PVC/PV，替代 Pod 按同名 PVC 重新挂载同一个 `volumeHandle`（同区同容量），
即演练里的 `retain_seconds` 窗口 + `inherit_from_drill` 原子申领。真实链路中
`app/provisioner.py` 的 supervisor/watcher 对应 provisioner 的
CreateVolume 轮询、超时换区与孤儿卷 GC；`app/store.py` 的 retention/claim 对应
StatefulSet PVC 保留策略下的卷复用与到期 GC；`app/simcloud.py` 的 control resolve
对应人为注入的云盘结果，便于演练和测试。

---

## 8. 交付核对（本次实际执行）

本轮在原有“超时换区 + 旧卷迟到清理”基线（54 项断言）之上，新增了
**StatefulSet 缩容原卷保留与接管**完整链路，并把自测扩充到 **115 项断言**。

**已完成并落入仓库（本轮改动）：**

- `app/schemas.py`：`DrillCreate.inherit_from_drill`；新增 `RetentionDeleteRequest`
  （`retain_seconds` 1–86400）。
- `app/config.py`：新增 `RETENTION_MAX_SECONDS`（默认 86400，Compose 设 3600）。
- `app/store.py`：新增 `Retention` 模型与 `ReclaimError`（稳定错误码 + details）；
  `Drill.retention` 与序列化（`retain_until`/ISO/`remaining_seconds`）；
  `begin_retention()`（bound→retained，容量不动）、
  `claim_retained_drill()`（锁内原子校验身份/截止/大小/原区→唯一申领成功→
  新生 drill 直接 bound 同一卷号、占用载体平移、取消旧 watcher、卷审计计数）、
  `begin_retention_expiry()`（到期把 active 保留切入**现有**删卷流程）、
  `list_retentions()`；`confirm_drill_deleted()` 同步把 retention 置 deleted；
  reset 清理 watcher 表。
- `app/simcloud.py`：`Volume` 增加 `reclaim_count` / `last_owner_drill_id`。
- `app/provisioner.py`：`submit_reclaim()`（不启 supervisor、不建盘）；
  `watch_retention_expiry()`（睡到截止→到期转换→复用 `delete_volume_with_retry`
  的失败重试与“确认删除才还容量”），每保留演练一个独立任务，互不阻塞。
- `app/api.py` / `app/main.py`：`POST /drills` 按 `inherit_from_drill` 分流并
  映射全部申领错误码；`DELETE /drills/{id}` 支持 `?retain_seconds=` 查询参数与
  JSON 体（含上限校验），保留路径启动到期 watcher；新增 `GET /api/v1/retentions`；
  OpenAPI 现 15 条路径，`/docs` 与 `/openapi.json` 正常。
- `docker-compose.yml` 增加 `RETENTION_MAX_SECONDS`；
  `examples/k8s-statefulset.yaml` 增加 `persistentVolumeClaimRetentionPolicy`
  及缩容接回原卷的映射注释。
- 新增 `scripts/reclaim-demo.sh`（7 幕 curl 引导演示，内置断言，约 30s，
  真实等待截止前后）；`scripts/selftest.py` 新增 Phase 7（截止前接管、三类失败
  原因、无新盘、并发唯一赢家、占用平移、旧源无删卷、新演练删卷）与
  Phase 8（短截止边界、越旧截止后旧 watcher 未删卷、截止后 `RETENTION_EXPIRED`、
  到期自动删卷失败重试→成功还容量、错峰两笔删卷 pending 互不阻塞），共 +61 项。
- 本 README 新增 4.8 节完整 curl 序列、错误码表、模型/不变量/配置/K8s 映射更新。

**已验证（在本沙箱内真实运行，2026-12-02）：**

- `/tmp/drill-venv`（uv 创建，Python 3.11.2）按 `requirements.txt` 钉版安装
  fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4；
  `python3 -m compileall app scripts` 与 `bash -n scripts/reclaim-demo.sh` 通过；
  `docker-compose.yml` 与 K8s 示例 YAML 解析通过；`/openapi.json` 生成成功且含
  新字段/新端点。
- `python3 scripts/selftest.py --spawn`（自启 30GiB 双区临时服务）：
  **115 passed, 0 failed**。
- 用与 Compose 完全相同的环境
  （`ZONE_CAPACITIES={"az-a":20,"az-b":20}`、`CREATE_TIMEOUT_SECONDS=2`、
  `DELETE_RETRY_DELAY_SECONDS=1`、`WAIT_POLL_SECONDS=0.5`、
  `RETENTION_MAX_SECONDS=3600`）以 `uvicorn app.main:app` 启动在
  127.0.0.1:8000：
  - `python3 scripts/selftest.py --base-url http://127.0.0.1:8000`：
    **115 passed, 0 failed**（含 20GiB 下两个 10Gi 到期卷恰好占满 az-a 的用例）；
  - `bash scripts/reclaim-demo.sh`：**退出码 0**，全部断言通过。实测要点：
    保留 6s 的卷在 Act 4 真实等待 6.57s 越过旧截止后，旧演练
    `delete_op_ids=[]`、卷仍 `available`（旧定时器已取消、锁内状态复查双保险）；
    Act 5 保留 4s 的卷到期自动出现 dop，截止后合法申领返回
    `409 RETENTION_EXPIRED`，自动删卷首次 resolve `failed` 后出现新 dop 重试，
    resolve `deleted` 后 `az-a held=0`；Act 6 两个后台并发申领一次 A 胜一次 B 胜
    （两次运行赢家不同），均恰好 1×201 + 1×409 `VOLUME_ALREADY_CLAIMED`，
    赢家卷号与源卷相同、`held=10`；Act 7 错峰 1s/3s 两卷的 dop 同时
    `pending/pending`，逐笔确认后容量依次 20→10→0；
  - `bash scripts/demo.sh`（原有换区/迟到清理/删卷重试演示）：**退出码 0**，
    新代码下旧链路无回归；
  - 服务日志中 **0 条 Traceback**，仅有预期的 retention 到期 INFO 与申领时
    watcher 取消日志。
- 另用手工 curl 复核了错误响应体：`RECLAIM_SIZE_MISMATCH` /
  `RECLAIM_ZONE_NOT_ALLOWED` / `DRILL_NOT_FOUND` / `VOLUME_ALREADY_CLAIMED` /
  `RETENTION_EXPIRED` 均为对应 HTTP 状态与结构化 `details`，失败后
  `GET /api/v1/volumes` 卷集合不变。

**未完成 / 本环境限制（如实说明）：**

- 本沙箱**没有 `docker` / `docker compose` / 任何容器运行时，也没有 Docker
  daemon/socket**（当前自身运行在容器内但未挂载 docker socket，且无 root/sudo），
  因此未能在此处实际执行 `docker compose up --build` 验证镜像构建与容器启动；
  已用与 Compose 相同的环境变量在宿主机直接运行等价 CMD
  （`uvicorn app.main:app --host 0.0.0.0 --port 8000`，依赖与
  `requirements.txt` 钉版一致）完成全部 HTTP 级验证，Compose/YAML 已通过解析
  与字段核对。在有 Docker 的机器上按第 1 节操作即可；若构建时拉取 PyPI 包失败，
  可放宽 `requirements.txt` 版本或配置内网镜像。
- 这是**进程内模拟**，没有对接真实 Kubernetes API / 云盘；K8s 清单仅为映射示例，
  未在集群中 apply；`persistentVolumeClaimRetentionPolicy` 的真实行为以集群版本
  为准（该字段在较新 K8s 为 GA/默认开启，旧版本需 feature gate）。
- 状态保存在内存，`/control/reset` 或重启即清空（演练 API 的预期行为）；
  未做鉴权/多副本（后台任务、保留定时器与台账依赖单进程 asyncio 锁；
  Compose 也只部署一个副本）。生产化时保留到期回收应改为持久化 + 独立 GC 控制器，
  申领应使用带唯一约束的持久化声明而非进程内锁。

**复现实验的最短命令：**

```bash
# 终端 A（有 Docker 时）
docker compose up --build
# 终端 B
bash scripts/demo.sh
bash scripts/reclaim-demo.sh
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
```

无 Docker 时（两个终端）：

```bash
# 终端 A：用 Compose 同款环境变量启动
python3 -m pip install -r requirements.txt   # 或 uv pip install -r requirements.txt
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 \
WAIT_POLL_SECONDS=0.5 RETENTION_MAX_SECONDS=3600 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 B：演示与自测
bash scripts/demo.sh                                              # 原换区/迟到清理演示
bash scripts/reclaim-demo.sh                                      # 原卷接管/到期回收演示
python3 scripts/selftest.py --base-url http://127.0.0.1:8000     # 115 项断言
# 或完全自包含、自动启停临时服务：
python3 scripts/selftest.py --spawn
```

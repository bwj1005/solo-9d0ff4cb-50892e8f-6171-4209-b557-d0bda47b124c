# NodeDrainPolicy CRD 迁移演练（FastAPI + SQLite）

演练 Kubernetes 自定义资源 **NodeDrainPolicy** 从旧版 `v1` 到新版 `v2` 的存储迁移。

- **旧格式 v1**：等待上限 `maxWaitSeconds` 放在 `spec` 顶层
- **新格式 v2**：等待上限收进 `spec.drainConfig`，顶层字段被拒绝
- 迁移期间两个版本的 API 都能读、都能写；**任何写入落库时统一归一化为 v2**
- 后台分批把历史旧策略改写为新格式，迁移过程中新写入的配置不被覆盖
- 迁移进度全部持久化在 SQLite，**进程重启后自动接着处理未迁策略**
- 仍存在旧格式策略时，停用旧版入口的请求会被拒绝并返回清单
- 停用确认后，先前已到达但尚未落库的旧版写入，在事务内再次校验闸口并拒绝（HTTP 410）
- **节点按名称登记**，排空控制器用节点标签解析唯一的生效 `NodeDrainPolicy`
- 选择器中的**每个标签都必须匹配**；匹配的策略中**选择器条件最多的一条**生效
- 任何节点出现**首位并列**（条件数最多的多个策略）时，整次写入回滚，并在 409
  响应中列出全部并列节点及各自的并列策略名；登记节点、改标签、v1/v2 写策略都适用
- 原胜出策略不再匹配时同样重新检查剩余策略是否并列（重写全量节点，不只受影响节点）
- 标签与策略改动并发时，若合并才造成并列，则由进程内写锁串行化：后提交者事务内
  看到先提交的改动并被拒绝，先提交的改动保留；互不冲突的改动双方都提交

## 节点与生效策略

`GET /api/v2/nodes/{name}/effective-policy` 返回：

| 字段 | 说明 |
| --- | --- |
| `node` | 节点名 |
| `matched` | 是否找到生效策略 |
| `policyName` | 生效策略名；未匹配为 `null` |
| `spec` | 生效配置，**始终为 v2 形态**（`maxWaitSeconds` 在 `drainConfig` 内） |
| `matchCount` | 该策略选择器的条件数 |
| `matchedSelector` | 该策略的选择器 |
| `reason` | 未匹配时为 `no-matching-policy`，明确告知没有策略选择该节点 |
| `ambiguousPolicies` | 备查用；正常写入路径下恒为空（并列在写入时即被拒绝） |

未登记的节点名返回 `404 NodeNotFound`。 并列若经由绕开 API 的直接写库产生，
查询返回 `409 PolicyAmbiguity` 并列出并列策略名，不会静默挑一条。

## 并列判定与回滚

- **登记节点**、**改标签**（`PUT /api/v2/nodes/{name}/labels`，整体替换标签集）、
  **v1/v2 写策略**（POST/PUT）在同一个 `BEGIN IMMEDIATE` 事务内先应用改动、再重新
  解析节点；发现任一节点首位并列即抛出并回滚，**整次写入不生效**。
- 策略写入后重新检查**全部**已登记节点：既覆盖新选择器选中的节点，也覆盖"原胜出
  策略移走后、剩余策略之间新出现的并列"。
- 并发场景由进程内写锁 + 数据库 IMMEDIATE 事务串行化：两笔改动若合并才并列，
  后提交的一笔在其事务内看到先提交的结果并返回 409，先提交者保留；互不冲突的
  两笔都成功。

## 目录结构

```
app/
  db.py           SQLite 连接、表结构、IMMEDIATE 写事务与进程内写锁
  schemas.py      v1/v2 的 Pydantic 模型（camelCase 别名，额外字段一律拒绝）
  normalizer.py   v1<->v2 归一化与读取投影；存储恒为 v2
  repository.py   事务仓储：CRUD、分批迁移、乐观锁、停用前置检查、节点解析与并列校验
  worker.py       后台迁移线程，状态只存在数据库，重启即续迁
  main.py         FastAPI 路由（/api/v1、/api/v2、/api/v2/nodes、/admin、/docs）
seed.py           播种 6 条旧格式 + 1 条新格式样例策略与 4 个登记节点（幂等，--reset 清空）
scripts/
  e2e_demo.py            真实 HTTP 端到端实测（含杀进程重启、并发写、迟到写入、节点解析与并列）
  add_legacy_policy.py   演练辅助：直接插入一条旧格式行（不走 API）
samples/          两份 CRD 样例（v1 / v2 的 JSON 形态）
tests/            28 项 pytest（含多线程并发、重启续迁、节点解析与并列/并发拒绝）
Dockerfile, docker-compose.yml
```

## 数据模型与关键不变量

表 `policies`：

| 列 | 说明 |
| --- | --- |
| `spec_json` | **始终以 v2 形态存储**；仅种子阶段的待迁行暂存原始 v1 形态并带 `is_legacy=1` |
| `is_legacy` | 1 = 等待后台迁移改写；任何 API 写入命中该行都会顺手清零 |
| `resource_version` | 乐观锁版本，每次改写 +1，批次迁移用 `WHERE resource_version=?` 防覆盖 |
| `generation` | 面向客户端的期望版本（`?expectedGeneration=` 冲突返回 409） |
| `migrated_at` | 该行完成 v2 改写的时间 |

另有 `nodes`（`name` 主键、`labels_json`、`generation`）、`migration_state`
（running / batch_size / last_name）、`migration_runs`（每批审计）、
`feature_flags`（`legacy_write_allowed` 闸口）。

并发正确性要点：

1. 所有写操作走 `BEGIN IMMEDIATE` 事务 + 进程内 `RLock`，请求线程与迁移线程串行化提交，杜绝 SQLITE_BUSY。
2. 迁移批次按 `resource_version` 条件更新；若该行期间被 API 改写，更新行数为 0，记为 conflict 且**绝不回写旧值**。
3. 旧版闸口检查位于写事务内部（不是请求解析时）：停用与写入谁后提交谁生效，因此"先到达、后落库"的 v1 写入也会被拒绝并回滚。
4. 并列检查同样在写事务内、在改动已应用之后执行；发现并列直接回滚，所以被拒的整次写入不会留下任何部分改动。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET/POST | `/api/v1/nodedrainpolicies` | 旧版入口；读时把 cap 投影回顶层，写时归一化为 v2 |
| GET/PUT | `/api/v1/nodedrainpolicies/{name}` | 同上，PUT 支持 `?expectedGeneration=` |
| GET/POST | `/api/v2/nodedrainpolicies` | 新版入口；拒绝顶层 `maxWaitSeconds`（422） |
| GET/PUT | `/api/v2/nodedrainpolicies/{name}` | 同上 |
| POST/GET | `/api/v2/nodes` | 登记节点 / 列出节点 |
| GET | `/api/v2/nodes/{name}` | 查询单个节点 |
| PUT | `/api/v2/nodes/{name}/labels` | 替换节点标签 |
| GET | `/api/v2/nodes/{name}/effective-policy` | 解析该节点的生效策略（v2 配置）/ 明确未匹配 |
| POST | `/admin/migration/batch?batchSize=2` | 手动执行一批改写 |
| POST | `/admin/migration/start` / `pause` | 后台工作线程开关 |
| GET | `/admin/migration/status` | 迁移状态与每批审计 |
| GET | `/admin/decommission/status` | 闸口状态 + 旧格式策略清单 |
| POST | `/admin/decommission/legacy` | 停用旧版写入口；有旧格式行则 409 并列清单 |

停用后：v1 写 → `410 LegacyEntryDecommissioned`；v1 读保持可用；v2 读写不受影响。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs （Swagger UI，可直接 Try it out）
```

容器启动命令先幂等执行 `seed.py` 再启动 uvicorn；SQLite 文件位于命名卷
`drain-data`（容器内 `/data/drain.db`），所以 `docker compose restart` /
`docker compose down && up` 后数据与迁移进度都在，自动续迁。

## 不用 Docker 的本地运行

```bash
python3 -m venv --without-pip .venv        # 本机 Debian 无 ensurepip 时
.venv/bin/python get-pip.py                # 引导 pip（如已具备可跳过）
.venv/bin/python -m pip install -r requirements.txt

.venv/bin/python seed.py --reset
.venv/bin/uvicorn app.main:app --reload --port 8000
# http://localhost:8000/docs
```

> 种子策略选择器刻意互不并列：例如 `drain-zone-a`（`zone=a`）与
> `drain-pool-edge`（`pool=edge`）都只带一个条件，但 `node-edge-1` 的标签是
> `{"pool":"edge","zone":"east"}`，不会同时命中它们；因此每个种子节点都只有唯一
> 生效策略。

### 手工演示流程

```bash
# 1. 看待迁清单（此时停用会 409）
curl -s localhost:8000/admin/decommission/status
curl -s -X POST localhost:8000/admin/decommission/legacy

# 2. 跑一批 / 打开后台自动迁移
curl -s -X POST "localhost:8000/admin/migration/batch?batchSize=2"
curl -s -X POST "localhost:8000/admin/migration/start"

# 3. 迁移期两版都能写（落库都是 v2）
curl -s -X POST localhost:8000/api/v1/nodedrainpolicies \
  -H 'content-type: application/json' --data @samples/legacy-v1-nodedrainpolicy.yaml.json
curl -s -X POST localhost:8000/api/v2/nodedrainpolicies \
  -H 'content-type: application/json' --data @samples/current-v2-nodedrainpolicy.yaml.json

# 4. 清零后停用，迟到的 v1 写入被 410 拒绝
curl -s -X POST localhost:8000/admin/decommission/legacy

# 5. 节点解析生效策略（种子已登记 node-edge-1 等节点）
curl -s localhost:8000/api/v2/nodes/node-edge-1/effective-policy
#    -> {"matched":true,"policyName":"drain-pool-edge","spec":{v2 形态},...}
curl -s localhost:8000/api/v2/nodes/unknown-node   # 未登记 -> 404

# 6. 登记节点 / 改标签 / 制造并列（409 整次回滚，列出节点与并列策略名）
curl -s -X POST localhost:8000/api/v2/nodes \
  -H 'content-type: application/json' --data '{"name":"node-x","labels":{"pool":"gpu"}}'
curl -s -X PUT localhost:8000/api/v2/nodes/node-x/labels \
  -H 'content-type: application/json' --data '{"labels":{"pool":"default"}}'
# 6b. 并列示例：先登记一个空标签节点，再写两条同选择器策略；两次中的
#     第二次会因任何节点不可见，不触发检查；把节点标签移入该选择器即 409：
curl -s -X POST localhost:8000/api/v2/nodes \
  -H 'content-type: application/json' --data '{"name":"node-tie","labels":{}}'
curl -s -X POST localhost:8000/api/v2/nodedrainpolicies \
  -H 'content-type: application/json' --data \
  '{"metadata":{"name":"p-tie-a"},"spec":{"nodeSelector":{"pool":"tie"},"drainConfig":{"maxWaitSeconds":60}}}'
curl -s -X POST localhost:8000/api/v2/nodedrainpolicies \
  -H 'content-type: application/json' --data \
  '{"metadata":{"name":"p-tie-b"},"spec":{"nodeSelector":{"pool":"tie"},"drainConfig":{"maxWaitSeconds":60}}}'
curl -s -X PUT localhost:8000/api/v2/nodes/node-tie/labels \
  -H 'content-type: application/json' --data '{"labels":{"pool":"tie"}}'
#    -> 409 PolicyAmbiguity，列出 node-tie 与 p-tie-a / p-tie-b，整次改动不生效
```

## 测试与实测

```bash
.venv/bin/python -m pytest tests/ -q          # 28 项单元/并发/重启/并列测试
.venv/bin/python scripts/e2e_demo.py          # 43 项真实 HTTP 端到端实测
```

实测覆盖：双版本读写、v2 拒绝旧形态、停用前置拒绝（附清单）、迁移批次与
v1/v2 多线程并发改写（新配置不被覆盖）、SIGTERM 杀掉进程后新进程续迁清零、
停用后迟到 v1 POST/PUT 返回 410 且未落库、节点登记/改标签/生效策略查询与未匹配
告知、v1/v2/节点/标签改动引发的首位并列整体回滚并列出并列策略、原胜出策略移走
后剩余并列复查、并发合并才并列时先提交者保留且互不冲突者都成功、`/docs` 与
OpenAPI 可访问。

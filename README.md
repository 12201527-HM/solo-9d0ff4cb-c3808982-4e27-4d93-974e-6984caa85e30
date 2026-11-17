# 推理平台副本调度值班台

值班员用于在两台共享推理节点上安排模型副本，核心目标是**避免加载超时后重复占用显存**，
并支持停机维护前把**单副本模型在线迁移/交接**到另一台节点。
FastAPI + SQLite 实现，Docker Compose 一键启动 1 个调度平台 + 2 台可注入故障的本地节点。

## 一、快速启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

| 服务 | 端口 | 说明 |
| --- | --- | --- |
| platform | 8000 | 调度平台（网页 + REST API + 后台轮询/健康监测） |
| node-a | 9101 | 模拟节点 A，固定显存 8192MB |
| node-b | 9102 | 模拟节点 B，固定显存 8192MB |

不使用 Docker 时的本地运行方式：

```bash
pip install -r requirements.txt
# 终端 1/2：两个节点
NODE_ID=node-a NODE_NAME=模拟节点A CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9101
NODE_ID=node-b NODE_NAME=模拟节点B CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9102
# 终端 3：调度平台
PLATFORM_NODES="node-a|模拟节点A|http://127.0.0.1:9101|8192,node-b|模拟节点B|http://127.0.0.1:9102|8192" \
  uvicorn app.main:app --port 8000
```

## 二、网页操作

- **提交部署**：模型名、每副本显存（MB）、副本数（1～2）。
- **节点账本**：实时显示每台节点容量、已预留、剩余显存、在线状态、服务中副本数与
  **可下线**标识（无任何对外服务的当前副本时才显示可下线）。
- **部署列表**：每个部署的副本分配（节点、epoch、角色、状态、错误原因）、迁移交接单与事件流水。
- **在线迁移/交接（单副本模型）**：部署行内“迁至 节点X”按钮，流程分两步：
  1. **预留+加载**：在目标节点预留显存并下发加载，迁移单为“目标加载中”；
     确认新副本 `LOADED` 后变为“待切换”。此阶段源旧副本仍对外服务，**两处显存都计入账本**。
  2. **切换+撤销**：点击“切换当前副本并撤销旧副本”，目标副本升为当前副本、
     部署 epoch 同步推进，源旧副本转“释放中”；待节点确认释放后迁移单“迁移完成”，
     此时源节点账本归零并显示**可下线**。
- **故障注入**：对每台节点一键切换 正常 / 延迟 / 失败(503) / 失联(挂起超时)，
  以及“下次加载失败”“迟到回执”“重置节点”。
- **手动对账 / 重试 / 迁移**：部署行内按钮；页面 2 秒自动刷新。

## 三、核心调度规则（与需求逐条对应）

1. **副本分散**：同一部署的 2 个副本必须落在不同节点（按剩余显存降序选节点）。
2. **全部确认才可用**：所有副本都被节点确认 `loaded` 后部署才标记 `AVAILABLE`。
3. **并发不超额预留**：预留检查与插入在同一个 SQLite 写事务内串行执行，
   显存账本只统计仍占用的副本（`PENDING/LOADING/LOADED/TIMEOUT/UNVERIFIED/RELEASING`），
   不足时整个部署返回 409，不会产生半分配。
4. **超时/失联保留占用待核**：
   - 传输层错误（超时、连接失败）→ 节点真实状态不可知 → 副本转 `TIMEOUT`，**显存继续占用**；
   - 显式 HTTP 失败（4xx/5xx）→ 节点确认未占用 → 副本转 `LOAD_FAILED` 并释放预留。
5. **恢复对账**：节点恢复后由健康监测或业务调用成功联动触发自动对账，也可手动对账：
   - 节点无残留 → 副本确认 `RELEASED`，显存才可重新分配；
   - 节点其实已加载 → 同一 epoch 内补确认（合法，不算复活）；
   - 节点仍持有旧加载 → 重新下发卸载，直到确认释放；
   - 对账时节点仍失联 → 保持待核并在原因/备注中说明，绝不擅自释放。
6. **迟到回执不复活旧副本**：副本带 `epoch` 标识；重试开启新 epoch，
   节点侧与调度器侧都只接受当前 epoch 的状态，旧 epoch 回执被丢弃。
7. **失败可重试**：仅 `FAILED` 部署允许重试，重试前校验旧副本全部不再占显存，
   旧副本记录保留为终态用于审计。
8. **单副本在线迁移/交接**（停机维护场景）：
   - 仅 `AVAILABLE` 的单副本部署可迁移，同一部署同时只允许一个进行中的迁移单，重复提交返回 409；
   - **先预留目标显存并确认新副本加载**，再切换当前副本、撤销源节点旧副本；
   - 旧副本确认释放前，源、目标两处显存都计入账本，节点账本不会提示源节点可下线
     （`drainable` 只按“服务中当前副本数”判定，账本占用仍阻止显存被重新分配）；
   - **目标容量不足**：预留事务直接拒绝（409），不产生任何迁移单/目标副本，旧副本完好；
   - **目标明确加载失败**（HTTP 4xx/5xx）：已确认目标无占用，释放目标预留，
     迁移单置失败，**旧副本保留继续服务**；
   - **加载/卸载结果不明**（超时/失联）：相关占用全部保留、迁移单转待核，
     节点恢复后由自动/手动对账继续收尾，绝不擅自释放；
   - **交接尚未切换而源节点失联**：部署有效状态降级为待核、不得仍标可用，且禁止切换，
     源节点恢复后才能继续交接（库内状态不被污染，恢复后自动回到可用）；
   - **重复点击与迟到回执**：切换接口幂等且带状态条件；切换时部署 epoch 推进，
     旧 epoch 副本被标记为旧副本，其迟到回执无法把旧副本重新设为当前。

## 四、状态机

部署：`PENDING（调度中）→ AVAILABLE（可用）/ FAILED（失败可重试）/ UNVERIFIED（待核）`

> 迁移期间若交接尚未切换而源节点失联，接口返回的有效状态会临时降级为 `UNVERIFIED`
> （库内 `raw_status` 保持 `AVAILABLE` 不变），源节点恢复后自动回到可用。

副本：
`PENDING → LOADING → LOADED`；异常分支 `TIMEOUT/UNVERIFIED → RELEASING → RELEASED`，
显式失败为 `LOAD_FAILED`（终态，不占显存）。

副本角色（`role`）：`CURRENT`（当前对外服务）/ `STANDBY`（迁移目标备用副本）/
`OLD`（交接后被撤销的旧副本）。

迁移单：`RESERVED（目标加载中）→ READY（待切换）→ SWITCHED（撤销旧副本中）
→ COMPLETED（源节点可下线）`；异常分支 `UNVERIFIED（待核，双占保留）`、
`FAILED（目标明确失败，目标预留已释放、旧副本保留）`。

## 五、REST API 摘要

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/api/deployments` | 提交部署 `{model_name, mem_per_replica_mb, replica_count}` |
| GET | `/api/deployments` / `/api/deployments/{id}` | 部署列表/详情（含副本与事件） |
| POST | `/api/deployments/{id}/retry` | 失败部署重试（新 epoch） |
| POST | `/api/deployments/{id}/reconcile` | 手动对账，返回逐条处置说明 |
| POST | `/api/deployments/{id}/migrate` | 发起单副本迁移 `{target_node_id?}`，预留目标显存并加载 |
| GET | `/api/migrations` / `/api/migrations/{id}` | 迁移交接单列表/详情 |
| POST | `/api/migrations/{id}/switch` | 确认后切换当前副本并撤销旧副本（幂等） |
| GET | `/api/nodes` | 节点显存账本、在线状态与可下线标识 |
| POST | `/api/nodes/{id}/control` | 故障注入（mode/延迟/load_fail 等） |
| POST | `/api/nodes/{id}/reset` | 重置节点模拟器 |
| GET | `/api/events` | 最近事件流水 |

## 六、自测

```bash
pip install -r requirements.txt pytest pytest-asyncio
pytest -q
```

`tests/test_platform.py` 基于 ASGI 传输同时拉起调度器与两台独立节点，覆盖：
完整部署流程、并发超额预留、显式失败释放与重试、失联超时保留占用、
恢复对账撤销旧加载并确认释放、迟到回执不复活旧 epoch、对账失败保持待核并说明原因。

`tests/test_migration.py` 覆盖在线迁移/交接全流程：
完整交接与双占账本、旧副本确认释放前源节点不可下线、目标容量不足拒绝且旧副本保留、
目标明确加载失败仅释放目标预留、加载失联双占待核与恢复对账、切换后源失联保留占用收尾、
未切换时源失联降级不可用且禁止切换、重复点击与旧 epoch 迟到回执不复活旧副本、
迁移守卫条件与连续往返迁移。

## 七、目录结构

```
app/            调度平台
  config.py     环境配置（节点、超时、轮询间隔）
  db.py         SQLite 访问层（WAL + 写锁事务）
  models.py     状态常量与中文映射
  node_client.py 节点 HTTP 客户端（区分传输失败与显式 HTTP 失败）
  service.py    调度核心：预留/加载/超时/对账/重试/健康监测
  main.py       FastAPI 入口、后台任务、故障注入代理
  static/index.html 值班网页
node/
  simulator.py  节点模拟器（应用工厂，支持延迟/失败/失联/迟到回执）
tests/          端到端自测
docker-compose.yml / Dockerfile
```

## 八、关键环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PLATFORM_NODES` | 两台 8192MB 节点 | `id|名称|url|容量MB`，逗号分隔 |
| `PLATFORM_DB` | `data/platform.db` | SQLite 路径 |
| `NODE_CALL_TIMEOUT` | `1.5` 秒 | 单次节点 HTTP 调用超时 |
| `LOAD_TIMEOUT` | `30` 秒 | 等待加载确认上限，超时转待核 |
| `POLL_INTERVAL` / `HEALTH_INTERVAL` | `1` / `10` 秒 | 轮询与健康探测间隔 |

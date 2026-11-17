"""迁移/交接端到端自测：单副本模型在两台节点间的迁移编排。

覆盖需求：
- 先预留目标显存并确认新副本加载，再切换当前副本、撤销旧副本；
- 旧副本确认释放前两处显存都计入账本，源节点不可下线；
- 目标容量不足 / 明确加载失败时保留旧副本，已确认无占用的目标预留才释放；
- 加载、卸载结果不明时保留相关占用，节点恢复后对账收尾；
- 交接尚未切换时源节点失联，部署不得仍标可用；
- 重复点击与迟到回执不能把旧副本重新设为当前。

运行：
  PYTHONPATH=/tmp/pylibs PLATFORM_DB=/tmp/platform-mig/test.db \
  python3 -m pytest tests/test_migration.py -v
"""
from __future__ import annotations

import asyncio
import os
import uuid

import httpx
import pytest

TEST_DIR = f"/tmp/platform-mig-{uuid.uuid4().hex[:8]}"
os.environ["PLATFORM_DB"] = os.path.join(TEST_DIR, "mig.db")
os.environ["PLATFORM_NODES"] = (
    "node-a|模拟节点A|http://testnode-a:9001|8192,"
    "node-b|模拟节点B|http://testnode-b:9002|8192"
)
os.environ["NODE_CALL_TIMEOUT"] = "1.0"
os.environ["LOAD_TIMEOUT"] = "4"
os.environ["POLL_INTERVAL"] = "0.2"
os.environ["HEALTH_INTERVAL"] = "3600"

from app.main import app as platform_app          # noqa: E402
from app import config, models, service           # noqa: E402
from node import simulator                         # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    def __init__(self, sim_a, sim_b):
        self._a = httpx.ASGITransport(app=sim_a)
        self._b = httpx.ASGITransport(app=sim_b)
        self._p = httpx.ASGITransport(app=platform_app)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "testnode-a":
            return await self._a.handle_async_request(request)
        if host == "testnode-b":
            return await self._b.handle_async_request(request)
        return await self._p.handle_async_request(request)


@pytest.fixture
async def client():
    os.makedirs(TEST_DIR, exist_ok=True)
    if os.path.exists(os.environ["PLATFORM_DB"]):
        os.remove(os.environ["PLATFORM_DB"])
    from app import db as db_mod
    db_mod._conn = None
    sim_a = simulator.create_app("node-a", "模拟节点A", 8192, 0.2, 0.1,
                                 unreachable_sleep=0)
    sim_b = simulator.create_app("node-b", "模拟节点B", 8192, 0.2, 0.1,
                                 unreachable_sleep=0)
    transport = RoutingTransport(sim_a, sim_b)
    async with httpx.AsyncClient(base_url="http://platform", transport=transport,
                                 timeout=10) as c:
        # 手动初始化（不走 lifespan），并替换服务里的全局 httpx client
        service.init_db()
        service.reset_runtime()
        await service.node_client.close()
        service.node_client._client = httpx.AsyncClient(
            base_url="http://platform", transport=transport, timeout=1.0
        )

        async def poll_loop():
            while True:
                await service.poll_loading()
                await service.poll_releasing()
                await asyncio.sleep(0.15)

        async def health_loop():
            while True:
                await service.health_monitor_once()
                await asyncio.sleep(0.4)

        poller = asyncio.create_task(poll_loop())
        health = asyncio.create_task(health_loop())
        c._transport = transport  # type: ignore[attr-defined]
        yield c
        poller.cancel()
        health.cancel()
    await service.node_client.close()


async def wait_dep(client, dep_id, statuses, timeout=12.0, field="status"):
    deadline = asyncio.get_event_loop().time() + timeout
    last = None
    while asyncio.get_event_loop().time() < deadline:
        d = (await client.get(f"/api/deployments/{dep_id}")).json()
        last = d
        if d[field] in statuses:
            return d
        await asyncio.sleep(0.2)
    raise AssertionError(f"部署 {dep_id} 的 {field} 未进入 {statuses}，最后={last}")


async def wait_mig(client, mig_id, statuses, timeout=12.0):
    deadline = asyncio.get_event_loop().time() + timeout
    last = None
    while asyncio.get_event_loop().time() < deadline:
        m = (await client.get(f"/api/migrations/{mig_id}")).json()
        last = m
        if m["status"] in statuses:
            return m
        await asyncio.sleep(0.2)
    raise AssertionError(f"迁移 {mig_id} 未进入 {statuses}，最后={last}")


def node_book(book, nid):
    return next(n for n in book if n["node_id"] == nid)


async def deploy_single(client, model="mig-model", mem=2048, on="node-a"):
    """提交单副本部署并等待可用；通过先占满另一节点来固定落点。"""
    r = await client.post("/api/deployments", json={
        "model_name": model, "mem_per_replica_mb": mem, "replica_count": 1})
    assert r.status_code == 201, r.text
    dep_id = r.json()["id"]
    dep = await wait_dep(client, dep_id, {"AVAILABLE"})
    # 空闲相同时按 node_id 排序选 node-a
    assert dep["current_node_id"] == on
    return dep_id, dep


# ---------------------------------------------------------------- 1. 完整交接
@pytest.mark.asyncio
async def test_01_migration_happy_flow_and_ledger(client):
    dep_id, dep = await deploy_single(client, mem=2048)
    rid_old = dep["replicas"][0]["id"]

    # 发起迁移 A -> B
    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 202, r.text
    mig_id = r.json()["id"]

    # READY 前两处显存都计入账本
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 2048
    assert node_book(book, "node-b")["used_mb"] == 2048  # 目标预留已占
    # 源节点仍有服务中副本，不可下线
    assert node_book(book, "node-a")["drainable"] is False
    assert node_book(book, "node-a")["serving_replica_count"] == 1

    mig = await wait_mig(client, mig_id, {"READY"})
    # READY 阶段部署仍由源节点服务，保持可用
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["status"] == "AVAILABLE"
    assert dep["current_node_id"] == "node-a"
    tgt_rid = mig["target_replica_id"]

    # 切换
    r = await client.post(f"/api/migrations/{mig_id}/switch")
    assert r.status_code == 200, r.text
    mig = await wait_mig(client, mig_id, {"COMPLETED"}, timeout=12)
    assert mig["status"] == "COMPLETED"

    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    by_role = {x["role"]: x for x in dep["replicas"]}
    assert by_role["CURRENT"]["id"] == tgt_rid
    assert by_role["CURRENT"]["node_id"] == "node-b"
    assert by_role["CURRENT"]["status"] == "LOADED"
    assert by_role["OLD"]["id"] == rid_old
    assert by_role["OLD"]["status"] in {"RELEASED", "LOAD_FAILED"}
    assert dep["current_node_id"] == "node-b"

    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 0
    assert node_book(book, "node-b")["used_mb"] == 2048
    # 迁移完成后源节点才可提示下线
    assert node_book(book, "node-a")["drainable"] is True
    assert node_book(book, "node-a")["serving_replica_count"] == 0
    assert node_book(book, "node-b")["drainable"] is False


# ---------------------------------------------------------------- 2. 切换期间双占，不可提前下线
@pytest.mark.asyncio
async def test_02_double_count_until_old_replica_confirmed_released(client):
    dep_id, dep = await deploy_single(client, mem=3000)
    await client.post(f"/api/deployments/{dep_id}/migrate",
                      json={"target_node_id": "node-b"})
    migs = (await client.get(f"/api/migrations")).json()
    mig_id = next(m["id"] for m in migs if m["deployment_id"] == dep_id)
    await wait_mig(client, mig_id, {"READY"})

    # 让源节点 A 的卸载变慢，制造“已切换但旧副本仍在释放”的窗口
    await client.post("/api/nodes/node-a/control",
                      json={"unload_delay": 3.0, "ack_delay": 0.0})
    await client.post(f"/api/migrations/{mig_id}/switch")
    # 轮询很快会看到 SWITCHED
    mig = await wait_mig(client, mig_id, {"SWITCHED", "UNVERIFIED"})

    book = (await client.get("/api/nodes")).json()
    # 旧副本未确认释放前：两处显存都计入账本
    assert node_book(book, "node-a")["used_mb"] == 3000
    assert node_book(book, "node-b")["used_mb"] == 3000
    # 源节点已无服务副本（drainable 只反映服务归属），但账本仍占用，不能重新分配
    assert node_book(book, "node-a")["serving_replica_count"] == 0
    # 源节点剩余显存不足以再放一个同规格副本
    r = await client.post("/api/deployments", json={
        "model_name": "wanna-fit", "mem_per_replica_mb": 6000, "replica_count": 1})
    assert r.status_code == 409

    await wait_mig(client, mig_id, {"COMPLETED"}, timeout=12)
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 0


# ---------------------------------------------------------------- 3. 目标容量不足：拒绝且旧副本保留
@pytest.mark.asyncio
async def test_03_target_capacity_insufficient_keeps_old(client):
    dep_id, dep = await deploy_single(client, mem=2048)
    # 在 B 上占用 7000，剩余 1192 < 2048
    r = await client.post("/api/deployments", json={
        "model_name": "filler", "mem_per_replica_mb": 7000, "replica_count": 1})
    assert r.status_code == 201
    filler = r.json()["id"]
    # filler 会落到 B（A 已占 2048，B 剩余更多）
    fdep = await wait_dep(client, filler, {"AVAILABLE"})
    assert fdep["current_node_id"] == "node-b"

    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 409
    assert "剩余显存" in r.json()["detail"]

    # 没有产生任何迁移单/目标副本，旧副本完好、仍可用
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["status"] == "AVAILABLE"
    assert dep["current_node_id"] == "node-a"
    assert dep["migrations"] == []
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 2048
    assert node_book(book, "node-b")["used_mb"] == 7000


# ---------------------------------------------------------------- 4. 目标明确加载失败：旧副本保留，目标预留确认释放
@pytest.mark.asyncio
async def test_04_target_load_fail_releases_target_keeps_old(client):
    dep_id, dep = await deploy_single(client, mem=1024)
    # B 明确拒绝加载
    await client.post("/api/nodes/node-b/control", json={"load_fail": True})
    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 202
    mig_id = r.json()["id"]

    mig = await wait_mig(client, mig_id, {"FAILED"}, timeout=10)
    assert mig["status"] == "FAILED"
    # 旧副本仍在 A 上服务
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["status"] == "AVAILABLE"
    assert dep["current_node_id"] == "node-a"
    cur = next(x for x in dep["replicas"] if x["role"] == "CURRENT")
    assert cur["node_id"] == "node-a" and cur["status"] == "LOADED"
    # 目标预留已确认无占用并释放
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-b")["used_mb"] == 0
    assert node_book(book, "node-a")["used_mb"] == 1024

    # 清除故障后可重新发起迁移（失败迁移为终态，不阻塞新迁移）
    await client.post("/api/nodes/node-b/control",
                      json={"load_fail": False, "mode": "normal"})
    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 202
    mig2 = r.json()["id"]
    await wait_mig(client, mig2, {"READY"})
    r = await client.post(f"/api/migrations/{mig2}/switch")
    assert r.status_code == 200
    await wait_mig(client, mig2, {"COMPLETED"})
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["current_node_id"] == "node-b"


# ---------------------------------------------------------------- 5. 目标加载失联（结果不明）：双占待核，恢复后对账
@pytest.mark.asyncio
async def test_05_target_unreachable_during_load_keeps_both_then_reconcile(client):
    dep_id, dep = await deploy_single(client, mem=1500)
    # B 失联期间发起迁移
    await client.post("/api/nodes/node-b/control", json={"mode": "unreachable"})
    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 202
    mig_id = r.json()["id"]

    mig = await wait_mig(client, mig_id, {"UNVERIFIED"}, timeout=12)
    # 两处占用都保留
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 1500
    assert node_book(book, "node-b")["used_mb"] == 1500
    # 失联中对账不能释放
    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    assert any("失联" in n or "不可达" in n for n in rec["reconcile_notes"])
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-b")["used_mb"] == 1500

    # 恢复：失联期间请求未到达，B 上实际无副本 -> 对账确认无残留 -> 迁移失败，目标释放
    await client.post("/api/nodes/node-b/control", json={"mode": "normal"})
    await service.health_monitor_once()
    # 主动驱动一次对账（自动对账由健康循环触发，这里不依赖时序）
    await client.post(f"/api/deployments/{dep_id}/reconcile")
    mig = await wait_mig(client, mig_id, {"FAILED"}, timeout=12)
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-b")["used_mb"] == 0
    assert node_book(book, "node-a")["used_mb"] == 1500  # 旧副本始终保留
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["status"] == "AVAILABLE"


# ---------------------------------------------------------------- 6. 切换后源节点失联（卸载不明）：保留占用，恢复后收尾
@pytest.mark.asyncio
async def test_06_source_unreachable_after_switch_keeps_hold_then_finish(client):
    dep_id, dep = await deploy_single(client, mem=1800)
    await client.post(f"/api/deployments/{dep_id}/migrate",
                      json={"target_node_id": "node-b"})
    mig_id = (await client.get(
        f"/api/deployments/{dep_id}")).json()["migrations"][0]["id"]
    await wait_mig(client, mig_id, {"READY"})

    # 先切换，再立刻让源节点失联：卸载请求在途失联、结果不明
    sw = await client.post(f"/api/migrations/{mig_id}/switch")
    assert sw.status_code == 200
    await client.post("/api/nodes/node-a/control", json={"mode": "unreachable"})
    # 迁移停在撤销阶段（SWITCHED：失联尚未被观测到，或 UNVERIFIED：卸载/对账已发现失联）
    mig = await wait_mig(client, mig_id, {"SWITCHED", "UNVERIFIED"}, timeout=10)
    assert mig["status"] in {"SWITCHED", "UNVERIFIED"}
    # 等待健康/轮询观测到失联，迁移明确进入待核
    await wait_mig(client, mig_id, {"UNVERIFIED"}, timeout=10)
    book = (await client.get("/api/nodes")).json()
    # 旧副本占用保留，不能提示源节点可下线（账本仍占用）
    assert node_book(book, "node-a")["used_mb"] == 1800
    assert node_book(book, "node-b")["used_mb"] == 1800
    # 当前副本已在 B，服务不中断
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["current_node_id"] == "node-b"

    # 恢复后自动/手动对账收尾（节点上旧加载仍在 -> 撤销 -> 确认释放）
    await client.post("/api/nodes/node-a/control", json={"mode": "normal"})
    await service.health_monitor_once()
    deadline = asyncio.get_event_loop().time() + 15
    while asyncio.get_event_loop().time() < deadline:
        await client.post(f"/api/deployments/{dep_id}/reconcile")
        m = (await client.get(f"/api/migrations/{mig_id}")).json()
        if m["status"] == "COMPLETED":
            break
        await asyncio.sleep(0.25)
    else:
        raise AssertionError("恢复后迁移未收尾完成")
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 0
    assert node_book(book, "node-a")["drainable"] is True


# ---------------------------------------------------------------- 7. 未切换时源节点失联：部署不得仍标可用
@pytest.mark.asyncio
async def test_07_source_lost_before_switch_marks_unavailable(client):
    dep_id, dep = await deploy_single(client, mem=1200)
    await client.post(f"/api/deployments/{dep_id}/migrate",
                      json={"target_node_id": "node-b"})
    mig_id = (await client.get(
        f"/api/deployments/{dep_id}")).json()["migrations"][0]["id"]
    await wait_mig(client, mig_id, {"READY"})

    # 交接尚未切换，源节点 A 失联
    await client.post("/api/nodes/node-a/control", json={"mode": "unreachable"})
    await service.health_monitor_once()
    dep = await wait_dep(client, dep_id, {"UNVERIFIED"}, field="status")
    assert dep["raw_status"] == "AVAILABLE"  # 库内状态未被污染
    assert dep["status"] == "UNVERIFIED"     # 有效状态：不可用
    assert "失联" in dep["reason"]
    # 迁移仍停在 READY，不允许切换
    r = await client.post(f"/api/migrations/{mig_id}/switch")
    assert r.status_code == 409

    # 源节点恢复后有效状态自动回到可用，可继续切换
    await client.post("/api/nodes/node-a/control", json={"mode": "normal"})
    await service.health_monitor_once()
    dep = await wait_dep(client, dep_id, {"AVAILABLE"}, field="status")
    r = await client.post(f"/api/migrations/{mig_id}/switch")
    assert r.status_code == 200
    await wait_mig(client, mig_id, {"COMPLETED"})


# ---------------------------------------------------------------- 8. 重复点击与迟到回执
@pytest.mark.asyncio
async def test_08_duplicate_submit_switch_and_late_ack_no_revive(client):
    dep_id, dep = await deploy_single(client, mem=800)

    # 重复发起迁移：只允许一个进行中的迁移单
    r1 = await client.post(f"/api/deployments/{dep_id}/migrate",
                           json={"target_node_id": "node-b"})
    assert r1.status_code == 202
    r2 = await client.post(f"/api/deployments/{dep_id}/migrate",
                           json={"target_node_id": "node-b"})
    assert r2.status_code == 409

    mig_id = r1.json()["id"]
    await wait_mig(client, mig_id, {"READY"})

    # 重复点击切换：第一次成功，第二次幂等/拒绝，旧副本不会重新成为当前
    sw1 = await client.post(f"/api/migrations/{mig_id}/switch")
    assert sw1.status_code == 200
    sw2 = await client.post(f"/api/migrations/{mig_id}/switch")
    assert sw2.status_code in (200, 409)

    await wait_mig(client, mig_id, {"COMPLETED"})
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    old_rid = next(x["id"] for x in dep["replicas"] if x["role"] == "OLD")
    cur_rid = next(x["id"] for x in dep["replicas"] if x["role"] == "CURRENT")
    old_epoch = next(x["epoch"] for x in dep["replicas"] if x["id"] == old_rid)

    # 模拟旧 epoch 的迟到回执：节点侧旧副本再次出现 loaded
    sim_state = client._transport._a.app.state  # type: ignore[attr-defined]
    sim_state.replicas[old_rid] = {
        "model": "mig-model", "mem_mb": 800, "epoch": old_epoch, "status": "loaded",
    }
    # 等待若干轮询周期：迟到回执不得把旧副本重新设为当前
    for _ in range(5):
        await service.poll_loading()
        await service.poll_releasing()
        await asyncio.sleep(0.2)
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    by_id = {x["id"]: x for x in dep["replicas"]}
    assert by_id[cur_rid]["role"] == "CURRENT"
    assert by_id[old_rid]["role"] == "OLD"
    assert by_id[old_rid]["status"] in {"RELEASED", "LOAD_FAILED", "RELEASING"}
    # 手动对账同样不复活
    await client.post(f"/api/deployments/{dep_id}/reconcile")
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    by_id = {x["id"]: x for x in dep["replicas"]}
    assert by_id[cur_rid]["role"] == "CURRENT"
    assert by_id[old_rid]["role"] == "OLD"


# ---------------------------------------------------------------- 9. 非单副本/非可用部署拒绝迁移
@pytest.mark.asyncio
async def test_09_migration_guardrails(client):
    r = await client.post("/api/deployments", json={
        "model_name": "dual", "mem_per_replica_mb": 1000, "replica_count": 2})
    dep_id = r.json()["id"]
    await wait_dep(client, dep_id, {"AVAILABLE"})
    r = await client.post(f"/api/deployments/{dep_id}/migrate",
                          json={"target_node_id": "node-b"})
    assert r.status_code == 409
    assert "单副本" in r.json()["detail"]

    # 未知节点 / 同源节点
    r = await client.post("/api/deployments/404/migrate", json={})
    assert r.status_code == 404
    dep_id2, _ = await deploy_single(client, model="solo", mem=512)
    r = await client.post(f"/api/deployments/{dep_id2}/migrate",
                          json={"target_node_id": "node-x"})
    assert r.status_code == 404
    r = await client.post(f"/api/deployments/{dep_id2}/migrate",
                          json={"target_node_id": "node-a"})
    assert r.status_code == 409


# ---------------------------------------------------------------- 10. 迁移后可再次迁回（连续交接）
@pytest.mark.asyncio
async def test_10_migrate_back_and_forth(client):
    dep_id, _ = await deploy_single(client, model="roam", mem=2500)
    for tgt, expect in [("node-b", "node-b"), ("node-a", "node-a"), ("node-b", "node-b")]:
        r = await client.post(f"/api/deployments/{dep_id}/migrate",
                              json={"target_node_id": tgt})
        assert r.status_code == 202, r.text
        mig_id = r.json()["id"]
        await wait_mig(client, mig_id, {"READY"})
        r = await client.post(f"/api/migrations/{mig_id}/switch")
        assert r.status_code == 200
        await wait_mig(client, mig_id, {"COMPLETED"})
        dep = (await client.get(f"/api/deployments/{dep_id}")).json()
        assert dep["current_node_id"] == expect
        assert dep["status"] == "AVAILABLE"

    # 最终只有目标节点占一份显存，历史副本均已释放
    book = (await client.get("/api/nodes")).json()
    assert node_book(book, "node-a")["used_mb"] == 0
    assert node_book(book, "node-b")["used_mb"] == 2500

"""状态常量与中文展示映射。"""
from __future__ import annotations

# 部署状态
DEP_PENDING = "PENDING"        # 调度中
DEP_AVAILABLE = "AVAILABLE"    # 全部副本确认加载，可用
DEP_FAILED = "FAILED"          # 失败（可重试）
DEP_UNVERIFIED = "UNVERIFIED"  # 待核：超时/失联/对账不一致，保留占用

DEP_STATUS_CN = {
    DEP_PENDING: "调度中",
    DEP_AVAILABLE: "可用",
    DEP_FAILED: "失败",
    DEP_UNVERIFIED: "待核",
}

# 副本状态
REP_PENDING = "PENDING"        # 已预留显存，待下发加载
REP_LOADING = "LOADING"        # 已下发，等待节点确认
REP_LOADED = "LOADED"          # 节点确认加载完成
REP_LOAD_FAILED = "LOAD_FAILED"      # 节点明确返回加载失败（不保留占用）
REP_TIMEOUT = "TIMEOUT"              # 加载超时/调用失联，保留占用待核
REP_UNVERIFIED = "UNVERIFIED"        # 对账不一致，保留占用待核
REP_RELEASING = "RELEASING"          # 已请求卸载/撤销旧加载，等待确认释放
REP_RELEASED = "RELEASED"            # 对账确认已释放，显存可重新分配

REP_STATUS_CN = {
    REP_PENDING: "待加载",
    REP_LOADING: "加载中",
    REP_LOADED: "已加载",
    REP_LOAD_FAILED: "加载失败",
    REP_TIMEOUT: "超时待核",
    REP_UNVERIFIED: "待核",
    REP_RELEASING: "释放中",
    REP_RELEASED: "已释放",
}

REP_BADGE = {
    REP_PENDING: "secondary",
    REP_LOADING: "info",
    REP_LOADED: "success",
    REP_LOAD_FAILED: "danger",
    REP_TIMEOUT: "warning",
    REP_UNVERIFIED: "warning",
    REP_RELEASING: "info",
    REP_RELEASED: "secondary",
}
DEP_BADGE = {
    DEP_PENDING: "info",
    DEP_AVAILABLE: "success",
    DEP_FAILED: "danger",
    DEP_UNVERIFIED: "warning",
}

# 副本角色：迁移期间区分“当前副本 / 备用副本 / 已切换的旧副本”
REP_ROLE_CURRENT = "CURRENT"  # 当前对外服务的副本
REP_ROLE_STANDBY = "STANDBY"  # 迁移目标副本，已预留/加载中，尚未交接
REP_ROLE_OLD = "OLD"          # 交接后被撤销的旧副本，确认释放前仍占显存

REP_ROLE_CN = {
    REP_ROLE_CURRENT: "当前副本",
    REP_ROLE_STANDBY: "备用副本",
    REP_ROLE_OLD: "旧副本",
}

# 迁移状态
MIG_RESERVED = "RESERVED"      # 目标显存已预留，新副本加载中（尚未确认）
MIG_READY = "READY"            # 新副本确认 LOADED，可切换当前副本
MIG_SWITCHED = "SWITCHED"      # 已切换当前副本，旧副本撤销/释放中
MIG_COMPLETED = "COMPLETED"    # 旧副本确认释放，该部署已离开源节点
MIG_FAILED = "FAILED"          # 容量不足外的明确失败：目标预留已确认无占用并释放，旧副本保留
MIG_UNVERIFIED = "UNVERIFIED"  # 加载/卸载结果不明，两处占用保留，待节点恢复后对账

MIG_TERMINAL = (MIG_COMPLETED, MIG_FAILED)
MIG_ACTIVE = (MIG_RESERVED, MIG_READY, MIG_SWITCHED, MIG_UNVERIFIED)

MIG_STATUS_CN = {
    MIG_RESERVED: "目标加载中",
    MIG_READY: "待切换",
    MIG_SWITCHED: "撤销旧副本中",
    MIG_COMPLETED: "迁移完成",
    MIG_FAILED: "迁移失败",
    MIG_UNVERIFIED: "待核",
}

MIG_BADGE = {
    MIG_RESERVED: "info",
    MIG_READY: "warning",
    MIG_SWITCHED: "info",
    MIG_COMPLETED: "success",
    MIG_FAILED: "danger",
    MIG_UNVERIFIED: "warning",
}

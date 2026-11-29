"""引擎元数据能力（v1.4.0，issues/04）

两类元数据：
1. ``enum_dict_keys()`` / ``enum_dict(key)`` —— 内置状态枚举字典（key 对齐 boot3：
   ``wf_process_define_state`` 等），value/label 与 Java enums 完全一致，杜绝集成方
   重复定义导致的值漂移；
2. ``HandlerRegistry`` —— SPI 实现清单（AssignmentHandler / CandidateHandler /
   FlowInterceptor），集成方显式注册可用实现（handlerName + 显示名/排序/分组），
   作为前端设计器字典源，与运行时引擎加载的 handlerName 天然一致。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .action_permission import action_permission_provider_meta
from .candidate import BUILTIN_CANDIDATE_SPECS

# ─── 枚举字典 ────────────────────────────────────────────────────────────────

@dataclass
class DictItem:
    """单个字典项"""
    value: str
    label: str

# 内置字典表（值顺序与 Java enums 声明顺序一致）
_DICTS: dict[str, list[DictItem]] = {
    "wf_process_define_state": [
        DictItem("0", "禁用"), DictItem("1", "启用"),
    ],
    "wf_process_instance_state": [
        DictItem("10", "进行中"), DictItem("20", "已完成"), DictItem("30", "已撤回"),
        DictItem("40", "强行终止"), DictItem("45", "已拒绝"), DictItem("50", "挂起"),
        DictItem("99", "已废弃"),
    ],
    "wf_process_submit_type": [
        DictItem("0", "发起申请"), DictItem("1", "同意申请"), DictItem("2", "拒绝申请"),
        DictItem("3", "退回上一步"), DictItem("4", "跳转"), DictItem("5", "重新提交"),
        DictItem("6", "退回发起人"), DictItem("7", "转办"), DictItem("20", "会签拒绝"),
    ],
    "wf_process_task_state": [
        DictItem("10", "进行中"), DictItem("20", "已完成"), DictItem("30", "已撤回"),
        DictItem("40", "强行终止"), DictItem("50", "挂起"), DictItem("99", "已废弃"),
    ],
    "wf_process_task_type": [
        DictItem("0", "主办"), DictItem("1", "协办"), DictItem("2", "记录"),
    ],
    "wf_process_task_perform_type": [
        DictItem("0", "普通参与"), DictItem("1", "会签参与"),
    ],
    "wf_countersign_type": [
        DictItem("0", "并行会签"), DictItem("1", "串行会签"),
    ],
}


def enum_dict_keys() -> list[str]:
    """内置枚举字典 key 清单（对齐 boot3 字典 key，存量前端零改动）"""
    return list(_DICTS.keys())


def enum_dict(key: str) -> list[DictItem]:
    """按 key 取字典（[{value, label}]），未知 key 返回空列表"""
    return list(_DICTS.get(key, []))


# ─── SPI 实现清单 ────────────────────────────────────────────────────────────

@dataclass
class HandlerMeta:
    """处理器元数据"""
    type: str                                      # 处理器类型名（AssignmentHandler / CandidateHandler / FlowInterceptor）
    className: str                                 # 节点配置的 handlerName（与字典 value 一致）
    displayName: str = ""                          # 显示名（字典 label）
    order: int = 0                                 # 排序（小在前）
    group: Optional[str] = None                    # 拦截器 pre/post 分组，可为空


BUILTIN_ASSIGNMENT_METAS: list[HandlerMeta] = [
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OperatorAssignmentHandler",
                displayName="流程发起人", order=-9999),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$ApplicantDeptLeaderAssignmentHandler",
                displayName="发起人所属部门经理", order=10),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$ApplicantDeptMainLeaderAssignmentHandler",
                displayName="发起人所属部门分管领导", order=20),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$DeptLeaderAssignmentHandler",
                displayName="当前用户所属部门经理", order=30),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$DeptMainLeaderAssignmentHandler",
                displayName="当前用户所属部门分管领导", order=40),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormFieldAssigneeHandler",
                displayName="根据表单字段值分配参与者", order=50),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$TaskRoleAssigneeHandler",
                displayName="根据任务节点唯一编码关联角色分配参与者", order=60),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.OrgUserAssignmentHandlers$TaskPostAssigneeHandler",
                displayName="根据任务节点唯一编码关联岗位分配参与者", order=65),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormUserDeptLeaderAssignmentHandler",
                displayName="表单指定用户所属部门经理", order=70),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormUserDeptMainLeaderAssignmentHandler",
                displayName="表单指定用户所属部门分管领导", order=80),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormDeptLeaderAssignmentHandler",
                displayName="表单指定部门负责人", order=90),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormDeptMainLeaderAssignmentHandler",
                displayName="表单指定部门分管领导", order=100),
    HandlerMeta(type="AssignmentHandler",
                className="com.mldong.jeeflow.interceptor.impl.FormPostAssignmentHandler",
                displayName="表单指定岗位分配参与者", order=110),
]


BUILTIN_CANDIDATE_METAS: list[HandlerMeta] = [
    HandlerMeta(type="CandidateHandler", className=spec.className,
                displayName=spec.displayName, order=spec.order)
    for spec in BUILTIN_CANDIDATE_SPECS
]


# issues/29（hub issues/248 跨语言续腿）：action 权限码映射 SPI 进内置清单
# （类型名/类名串取自 ``action_permission_provider_meta``，与 java HandlerRegistry
# ／go ／c# ／rust 的登记逐字一致；集成方可覆盖注册）
_ACTION_PERM_TYPE, _ACTION_PERM_CLASS = action_permission_provider_meta()
BUILTIN_ACTION_PERMISSION_METAS: list[HandlerMeta] = [
    HandlerMeta(type=_ACTION_PERM_TYPE, className=_ACTION_PERM_CLASS,
                displayName="action 权限码默认映射（boot3 注解语义归纳）", order=0),
]


class HandlerRegistry:
    """处理器注册中心（可选能力：不注册不影响引擎加载行为）

    构造即内置通用 AssignmentHandler 元数据（注册名与 Java 类全限定名一致，跨语言通用）
    ＋ 六枚 CandidateHandler 元数据（issues/260，与运行时共用内置清单）
    ＋ 1 条 ActionPermissionProvider 内置默认件元数据（issues/29）。
    """

    def __init__(self):
        self._handlers: dict[str, list[HandlerMeta]] = {}
        self.register_all(BUILTIN_ASSIGNMENT_METAS)
        self.register_all(BUILTIN_CANDIDATE_METAS)
        self.register_all(BUILTIN_ACTION_PERMISSION_METAS)

    def register(self, meta: HandlerMeta) -> None:
        self._handlers.setdefault(meta.type, []).append(meta)

    def register_all(self, metas: list[HandlerMeta]) -> None:
        for m in metas:
            self.register(m)

    def list_handlers(self, type_name: str) -> list[HandlerMeta]:
        """按处理器类型列出（按 order 升序）"""
        return sorted(self._handlers.get(type_name, []), key=lambda m: m.order)

    def list_handlers_group(self, type_name: str, group: str) -> list[HandlerMeta]:
        """按处理器类型 + 分组列出（拦截器 pre/post）"""
        return sorted(
            (m for m in self._handlers.get(type_name, []) if m.group == group),
            key=lambda m: m.order)

    def list_handler_types(self) -> list[str]:
        """已注册的处理器类型名清单"""
        return list(self._handlers.keys())

"""内置候选人处理器（issues/260）——注册名与 Java FQCN 逐字一致。

处理器只返回用户 ID 列表；候选页负责统一补姓名、部门并分页。旧自定义
``CandidateHandler.handle(node)`` 与上下文重载 ``handle(node, context)`` 均可用，
运行时适配器按方法签名选择调用形状，不捕获处理器内部 TypeError 来猜重载。
"""
from __future__ import annotations

import inspect
import re
from abc import ABC, abstractmethod
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional, Union

from .model import FlowModel, FlowNode, ProcessInstance, ProcessTask
from .spi import OrgUserProvider, PostUserProvider


# ─── 注册名（Java FQCN，八语言通用）────────────────────────────────────────────

HANDLER_GLOBAL_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.GlobalCandidateHandler"
HANDLER_POST_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.PostCandidateHandler"
HANDLER_DEPT_LEADER_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.DeptLeaderCandidateHandler"
HANDLER_DEPT_MAIN_LEADER_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.DeptMainLeaderCandidateHandler"
HANDLER_SAME_AS_ASSIGNEE_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.SameAsAssigneeCandidateHandler"
HANDLER_FORM_FIELD_CANDIDATE = "com.mldong.jeeflow.interceptor.impl.FormFieldCandidateHandler"

_NUMBER_SUFFIX_PATTERN = re.compile(r"^(.+?)_(\d+)$")
_CANDIDATE_SOURCE_KEYS = (
    "candidateUsers", "candidateGroups", "candidatePosts", "candidateDeptIds",
)


ActorResolver = Callable[..., Union[list[str], Awaitable[list[str]]]]


@dataclass
class CandidateContext:
    """候选页构造的轻量执行上下文，不建任务、不写仓储、不触发事件。"""

    node: Optional[FlowNode] = None
    process_instance: Optional[ProcessInstance] = None
    process_task: Optional[ProcessTask] = None
    operator: str = ""
    args: dict[str, Any] = field(default_factory=dict)
    process_model: Optional[FlowModel] = None
    # 复用 EngineImpl.resolve_default_actors；显式回调避免候选人模块反向依赖引擎模块。
    default_actor_resolver: Optional[ActorResolver] = field(default=None, repr=False)


class CandidateHandler(ABC):
    """候选人处理接口。

    ``context`` 可选参数等价于 Java 的上下文重载；旧实现只覆盖
    ``handle(node)`` 仍满足抽象接口，由 :func:`invoke_candidate_handler` 适配。
    """

    @abstractmethod
    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        """返回用户 ID 列表；字段缺失、Provider 缺失或查询失败均返回空列表。"""
        ...


async def _await_maybe(value):
    return await value if inspect.isawaitable(value) else value


def normalize_user_ids(raw: Any) -> list[str]:
    """Provider/处理器结果归一：trim、丢空、保序去重；裸字符串是一个完整 ID。"""
    if raw is None or isinstance(raw, Mapping):
        return []
    if isinstance(raw, str):
        items = [raw]
    elif isinstance(raw, Collection):
        items = raw
    else:
        items = [raw]
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item is None:
            continue
        user_id = str(item).strip()
        if user_id != "" and user_id not in seen:
            seen.add(user_id)
            result.append(user_id)
    return result


def split_values(value: Any) -> list[str]:
    """候选源值归一：逗号串拆分；数组元素不二次拆逗号；保序去重。

    ``None``、空串/纯空白、空集合与映射均折成空列表；``0``/``"0"`` 是合法值。
    """
    if value is None or isinstance(value, Mapping):
        return []
    if isinstance(value, str):
        items = value.split(",")
    elif isinstance(value, Collection):
        items = value
    else:
        items = [value]
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item is None:
            continue
        token = str(item).strip()
        if token != "" and token not in seen:
            seen.add(token)
            result.append(token)
    return result


def find_field_value(args: Optional[Mapping[str, Any]], node_key: Any) -> Any:
    """FormField 四档查找，顺序即优先级；键存在即命中，``None`` 也不回退。"""
    if args is None or node_key is None or str(node_key) == "":
        return None
    key = str(node_key)
    if "f_" + key in args:
        return args["f_" + key]
    if key in args:
        return args[key]
    if "#" in key:
        field_name = key.rsplit("#", 1)[1]
        if field_name != "":
            if field_name in args:
                return args[field_name]
            if "f_" + field_name in args:
                return args["f_" + field_name]
    match = _NUMBER_SUFFIX_PATTERN.match(key)
    if match:
        base = match.group(1)
        if "f_" + base in args:
            return args["f_" + base]
        if base in args:
            return args[base]
    return None


def _node_properties(node: Any) -> Mapping[str, Any]:
    if node is None:
        return {}
    if isinstance(node, Mapping):
        return node
    return getattr(node, "properties", None) or {}


def has_candidate_source(node: Any) -> bool:
    """区分“未配置候选”与“已配置但解析为空”。"""
    props = _node_properties(node)
    if not props:
        return False
    handler = props.get("candidateHandler")
    if handler is not None and str(handler).strip() != "":
        return True
    for key in _CANDIDATE_SOURCE_KEYS:
        if split_values(props.get(key)):
            return True
    # 与 Java CandidateSupport 同形；candidateHandler 非空已先命中，保留此支便于语义自证。
    return (handler is not None
            and str(handler).strip().endswith("SameAsAssigneeCandidateHandler")
            and (str(props.get("assignee") or "").strip() != ""
                 or str(props.get("assignmentHandler") or "").strip() != ""))


async def invoke_candidate_handler(handler: Any, node: Optional[FlowNode],
                                   context: Optional[CandidateContext]) -> list[str]:
    """调用旧 ``handle(node)`` 或新 ``handle(node, context)``，并归一结果。

    通过签名选择调用形状，绝不靠捕获 ``TypeError`` 判断——那会把处理器自身抛出的
    ``TypeError`` 误当成“旧签名”，从而悄悄改调用两次。
    """
    method = handler.handle
    try:
        params = list(inspect.signature(method).parameters.values())
    except (TypeError, ValueError):
        params = []
    positional = [p for p in params
                  if p.kind in (inspect.Parameter.POSITIONAL_ONLY,
                                inspect.Parameter.POSITIONAL_OR_KEYWORD)]
    var_positional = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    if var_positional or len(positional) >= 2:
        result = method(node, context)
    else:
        keyword_context = next((p.name for p in params
                                if p.kind == inspect.Parameter.KEYWORD_ONLY
                                and p.name in ("context", "execution")), None)
        result = method(node, context=context) if keyword_context else method(node)
    return normalize_user_ids(await _await_maybe(result))


async def _query_user_ids(query: Callable[[str], Any], key: str) -> list[str]:
    try:
        return normalize_user_ids(await _await_maybe(query(key)))
    except Exception:  # noqa: BLE001 —— 单条来源失败跳过，不影响其余来源
        return []


class GlobalCandidateHandler(CandidateHandler):
    """指定用户和角色候选人：默认用户先入，角色来源按输入顺序并入。"""

    def __init__(self, org_prov: Optional[OrgUserProvider] = None):
        self.org_prov = org_prov

    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        props = _node_properties(node)
        result = split_values(props.get("candidateUsers"))
        if self.org_prov is not None:
            for role_code in split_values(props.get("candidateGroups")):
                result.extend(await _query_user_ids(self.org_prov.find_by_role, role_code))
        return normalize_user_ids(result)


class PostCandidateHandler(CandidateHandler):
    """指定岗位候选人：岗位编码去重后逐个查询，单岗失败跳过。"""

    def __init__(self, post_prov: Optional[PostUserProvider] = None):
        self.post_prov = post_prov

    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        if self.post_prov is None:
            return []
        result: list[str] = []
        for post_code in split_values(_node_properties(node).get("candidatePosts")):
            result.extend(await _query_user_ids(self.post_prov.find_by_post, post_code))
        return normalize_user_ids(result)


class _DeptCandidateHandler(CandidateHandler):
    main_leader = False

    def __init__(self, org_prov: Optional[OrgUserProvider] = None):
        self.org_prov = org_prov

    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        if self.org_prov is None:
            return []
        query = (self.org_prov.find_dept_main_leaders if self.main_leader
                 else self.org_prov.find_dept_leaders)
        result: list[str] = []
        for dept_id in split_values(_node_properties(node).get("candidateDeptIds")):
            result.extend(await _query_user_ids(query, dept_id))
        return normalize_user_ids(result)


class DeptLeaderCandidateHandler(_DeptCandidateHandler):
    """指定部门负责人候选人。"""


class DeptMainLeaderCandidateHandler(_DeptCandidateHandler):
    """指定部门分管领导候选人。"""

    main_leader = True


class SameAsAssigneeCandidateHandler(CandidateHandler):
    """与下一节点默认办理人一致；复用任务创建解析且忽略 tf_nextNodeOperator。"""

    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        if node is None or context is None or context.default_actor_resolver is None:
            return []
        try:
            actors = await _await_maybe(context.default_actor_resolver(
                node, context.process_instance, context.operator, context.args))
        except Exception:  # noqa: BLE001 —— 默认参与者解析失败按空候选处理
            return []
        return normalize_user_ids(actors)


class FormFieldCandidateHandler(CandidateHandler):
    """按目标节点编码从执行变量四档查找用户 ID。"""

    async def handle(self, node: Optional[FlowNode],
                     context: Optional[CandidateContext] = None) -> list[str]:
        if node is None or context is None:
            return []
        return split_values(find_field_value(context.args, node.id))


@dataclass(frozen=True)
class CandidateHandlerSpec:
    """内置候选处理类元数据；元数据与运行时注册共用这一份清单。"""

    className: str
    displayName: str
    order: int


BUILTIN_CANDIDATE_SPECS: tuple[CandidateHandlerSpec, ...] = (
    CandidateHandlerSpec(HANDLER_GLOBAL_CANDIDATE, "指定用户和角色候选人", -9999),
    CandidateHandlerSpec(HANDLER_POST_CANDIDATE, "指定岗位候选人", 120),
    CandidateHandlerSpec(HANDLER_DEPT_LEADER_CANDIDATE, "指定部门负责人候选人", 130),
    CandidateHandlerSpec(HANDLER_DEPT_MAIN_LEADER_CANDIDATE, "指定部门分管领导候选人", 140),
    CandidateHandlerSpec(HANDLER_SAME_AS_ASSIGNEE_CANDIDATE, "与下一节点办理人一致候选人", 150),
    CandidateHandlerSpec(HANDLER_FORM_FIELD_CANDIDATE, "表单字段候选人", 160),
)


def register_builtin_candidates(registry, org_prov: Optional[OrgUserProvider] = None,
                                post_prov: Optional[PostUserProvider] = None) -> None:
    """按 Java FQCN 注册六枚内置候选处理类；不作为全局候选自动执行。"""
    handlers = {
        HANDLER_GLOBAL_CANDIDATE: GlobalCandidateHandler(org_prov),
        HANDLER_POST_CANDIDATE: PostCandidateHandler(post_prov),
        HANDLER_DEPT_LEADER_CANDIDATE: DeptLeaderCandidateHandler(org_prov),
        HANDLER_DEPT_MAIN_LEADER_CANDIDATE: DeptMainLeaderCandidateHandler(org_prov),
        HANDLER_SAME_AS_ASSIGNEE_CANDIDATE: SameAsAssigneeCandidateHandler(),
        HANDLER_FORM_FIELD_CANDIDATE: FormFieldCandidateHandler(),
    }
    for spec in BUILTIN_CANDIDATE_SPECS:
        registry.register_candidate(spec.className, handlers[spec.className])

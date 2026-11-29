"""issues/260 · Python 内置候选人处理类与元数据/运行时一致性。"""
import inspect

import pytest

from jeeflow import (
    HANDLER_DEPT_LEADER_CANDIDATE, HANDLER_DEPT_MAIN_LEADER_CANDIDATE,
    HANDLER_FORM_FIELD_CANDIDATE, HANDLER_GLOBAL_CANDIDATE,
    HANDLER_POST_CANDIDATE, HANDLER_SAME_AS_ASSIGNEE_CANDIDATE,
    CandidateContext, CandidateHandler, DeptLeaderCandidateHandler,
    DeptMainLeaderCandidateHandler, FormFieldCandidateHandler,
    GlobalCandidateHandler, PostCandidateHandler, SameAsAssigneeCandidateHandler,
    EngineExtensions, EngineImpl, HandlerRegistry, MemoryRepository,
    OrgUserProvider, PostUserProvider,
    invoke_candidate_handler, register_builtin_assignments,
)
from jeeflow.candidate import (
    BUILTIN_CANDIDATE_SPECS, find_field_value, has_candidate_source,
    normalize_user_ids, split_values,
)
from jeeflow.metadata import HandlerRegistry as MetaRegistry
from jeeflow.model import FlowNode, ProcessInstance


class _OrgProv(OrgUserProvider):
    def __init__(self):
        self.role_calls = []
        self.leader_calls = []
        self.main_calls = []

    async def find_by_role(self, role_code):
        self.role_calls.append(role_code)
        if role_code == "BAD":
            raise RuntimeError("bad role")
        return {
            "R1": ["role1", "shared"],
            "R2": ["shared", "role2"],
            "0": ["zeroRole"],
        }.get(role_code)

    async def find_dept_leaders(self, dept_id):
        self.leader_calls.append(dept_id)
        if dept_id == "BAD":
            raise RuntimeError("bad dept")
        return {
            "D1": ["leader1", "shared"],
            "D2": ["shared", "leader2"],
            "0": ["zeroLeader"],
        }.get(dept_id)

    async def find_dept_main_leaders(self, dept_id):
        self.main_calls.append(dept_id)
        if dept_id == "BAD":
            raise RuntimeError("bad dept")
        return {
            "D1": ["boss1", "shared"],
            "D2": ["shared", "boss2"],
            "0": ["zeroBoss"],
        }.get(dept_id)


class _PostProv(PostUserProvider):
    def __init__(self):
        self.calls = []

    async def find_by_post(self, post_code):
        self.calls.append(post_code)
        if post_code == "BAD":
            raise RuntimeError("bad post")
        return {
            "P1": ["post1", "shared"],
            "P2": ["shared", "post2"],
            "0": ["zeroPost"],
        }.get(post_code)


def _node(node_id="review", **props):
    return FlowNode(id=node_id, type="snaker:task", properties=props)


def _context(args=None, node=None, resolver=None, instance=None):
    return CandidateContext(
        node=node or _node(),
        process_instance=instance or ProcessInstance(operator="applicant1"),
        operator="operator1",
        args=dict(args or {}),
        default_actor_resolver=resolver,
    )


# ─── 通用值归一与来源探测 ────────────────────────────────────────────────────

@pytest.mark.parametrize("raw,expected", [
    (None, []),
    ("", []),
    (" , ", []),
    (" u1, u2,u1 ", ["u1", "u2"]),
    (["u1,u2", " u3 ", "u1,u2", None, ""], ["u1,u2", "u3"]),
    (("u2", "u1", "u2"), ["u2", "u1"]),
    (0, ["0"]),
    ("0", ["0"]),
    ({"not": "a list"}, []),
])
def test_split_values_shape_order_zero_and_dedup(raw, expected):
    assert split_values(raw) == expected


def test_provider_user_ids_are_trimmed_deduped_without_splitting_bare_string():
    assert normalize_user_ids([" u1 ", "shared", None, "", "u1", 0]) == ["u1", "shared", "0"]
    assert normalize_user_ids("u1,u2") == ["u1,u2"]


@pytest.mark.parametrize("props,expected", [
    ({}, False),
    ({"candidateUsers": ""}, False),
    ({"candidateGroups": [" ", None]}, False),
    ({"candidateHandler": "  "}, False),
    ({"candidateUsers": 0}, True),
    ({"candidateGroups": ["R1"]}, True),
    ({"candidatePosts": "P1"}, True),
    ({"candidateDeptIds": [0]}, True),
    ({"candidateHandler": "custom.Handler"}, True),
])
def test_has_candidate_source_distinguishes_unconfigured_and_empty(props, expected):
    assert has_candidate_source(_node(**props)) is expected


# ─── Global / Post / Dept ──────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_global_unions_users_roles_and_skips_failed_role():
    org = _OrgProv()
    handler = GlobalCandidateHandler(org)
    node = _node(candidateUsers=" user1,shared,user1 ", candidateGroups=["R1", "BAD", "R2", "R1"])
    assert await handler.handle(node) == ["user1", "shared", "role1", "role2"]
    assert org.role_calls == ["R1", "BAD", "R2"]


@pytest.mark.asyncio
async def test_global_missing_provider_and_empty_values_are_empty():
    assert await GlobalCandidateHandler().handle(
        _node(candidateUsers="u1", candidateGroups="R1")) == ["u1"]
    assert await GlobalCandidateHandler().handle(None) == []
    assert await GlobalCandidateHandler(_OrgProv()).handle(
        _node(candidateUsers=None, candidateGroups=" , ")) == []


@pytest.mark.asyncio
async def test_post_merges_array_posts_dedupes_and_skips_failure():
    post = _PostProv()
    handler = PostCandidateHandler(post)
    node = _node(candidatePosts=["P1", "P2", "BAD", "P1", 0, ""])
    assert await handler.handle(node) == ["post1", "shared", "post2", "zeroPost"]
    assert post.calls == ["P1", "P2", "BAD", "0"]


@pytest.mark.asyncio
async def test_post_comma_string_zero_missing_provider_and_all_failure():
    post = _PostProv()
    assert await PostCandidateHandler(post).handle(
        _node(candidatePosts="P2, P1, P2")) == ["shared", "post2", "post1"]
    assert post.calls == ["P2", "P1"]
    assert await PostCandidateHandler().handle(_node(candidatePosts="P1")) == []
    assert await PostCandidateHandler(_PostProv()).handle(_node(candidatePosts=None)) == []
    assert await PostCandidateHandler(_PostProv()).handle(_node(candidatePosts="BAD")) == []


@pytest.mark.asyncio
async def test_department_handlers_use_distinct_leader_spi_and_skip_failure():
    org = _OrgProv()
    node = _node(candidateDeptIds="D1,D2,BAD,D1,0")
    assert await DeptLeaderCandidateHandler(org).handle(node) == [
        "leader1", "shared", "leader2", "zeroLeader",
    ]
    assert await DeptMainLeaderCandidateHandler(org).handle(node) == [
        "boss1", "shared", "boss2", "zeroBoss",
    ]
    assert org.leader_calls == ["D1", "D2", "BAD", "0"]
    assert org.main_calls == ["D1", "D2", "BAD", "0"]


@pytest.mark.asyncio
async def test_department_array_elements_are_not_resplit_and_missing_provider_is_empty():
    org = _OrgProv()
    assert await DeptLeaderCandidateHandler(org).handle(
        _node(candidateDeptIds=["D1,D2", "D2"])) == ["shared", "leader2"]
    assert org.leader_calls == ["D1,D2", "D2"]
    assert await DeptLeaderCandidateHandler().handle(_node(candidateDeptIds="D1")) == []
    assert await DeptMainLeaderCandidateHandler(_OrgProv()).handle(
        _node(candidateDeptIds=[])) == []


# ─── FormField 四档查找 ────────────────────────────────────────────────────────

FIELD_CASES = [
    ("f_ 节点键优先", "review", {"f_review": "u1,u2", "review": "wrong"}, ["u1", "u2"]),
    ("裸名回落", "review", {"review": "u2"}, ["u2"]),
    ("# 最后一段裸名优先", "dept#old#approver",
     {"approver": "u3", "f_approver": "wrong"}, ["u3"]),
    ("# 裸名缺失回落 f_", "dept#approver", {"f_approver": "u4"}, ["u4"]),
    ("_NN 去后缀先 f_", "review_01",
     {"f_review": "u5", "review": "wrong"}, ["u5"]),
    ("_NN 去后缀裸名回落", "review_01", {"review": "u6"}, ["u6"]),
    ("_NN 惰性 base", "a_b_01", {"f_a_b": "u7", "f_a": "wrong"}, ["u7"]),
    ("键存在且 null 不回退", "review", {"f_review": None, "review": "wrong"}, []),
    ("全部缺失", "review", {"other": "u8"}, []),
    ("空 base 不匹配", "_01", {"f_": "u9"}, []),
    ("非数字尾不匹配", "review_01x", {"review": "wrong"}, []),
    ("尾随 # 不读空字段", "review#", {"": "wrong", "f_": "wrong2"}, []),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("label,node_id,args,expected", FIELD_CASES, ids=[case[0] for case in FIELD_CASES])
async def test_form_field_four_tier_lookup(label, node_id, args, expected):
    handler = FormFieldCandidateHandler()
    assert await handler.handle(_node(node_id), _context(args)) == expected, label


@pytest.mark.asyncio
async def test_form_field_array_elements_are_not_resplit_zero_is_legal_and_ids_dedup():
    handler = FormFieldCandidateHandler()
    node = _node("review")
    context = _context({"f_review": [" u1,u2 ", "u3", "u1,u2", 0, None, " "]})
    assert await handler.handle(node, context) == ["u1,u2", "u3", "0"]


def test_find_field_value_uses_key_presence_not_truthiness():
    assert find_field_value({"f_review": None, "review": "wrong"}, "review") is None
    assert find_field_value({"f_review": 0, "review": "wrong"}, "review") == 0


# ─── SameAsAssignee：复用默认解析，忽略 tf_nextNodeOperator ─────────────────────

@pytest.mark.asyncio
async def test_same_as_assignee_resolves_fixed_variable_and_applicant_but_ignores_tf_next():
    registry = HandlerRegistry()
    register_builtin_assignments(registry)
    engine = EngineImpl(MemoryRepository())
    engine.set_extensions(EngineExtensions(registry=registry))
    handler = SameAsAssigneeCandidateHandler()
    instance = ProcessInstance(operator="applicant1")

    node = _node(assignee="applicant, leader ,leader")
    context = _context({"leader": ["u1", "u2"], "tf_nextNodeOperator": "wrong"},
                       node, engine.resolve_default_actors, instance)
    assert await handler.handle(node, context) == ["applicant1", "u1", "u2"]

    node = _node(assignee="manager")
    context = _context({"manager": "u3"}, node, engine.resolve_default_actors, instance)
    assert await handler.handle(node, context) == ["u3"]


@pytest.mark.asyncio
async def test_same_as_assignee_uses_assignment_handler_only_when_assignee_empty():
    registry = HandlerRegistry()
    register_builtin_assignments(registry)
    engine = EngineImpl(MemoryRepository())
    engine.set_extensions(EngineExtensions(registry=registry))
    handler = SameAsAssigneeCandidateHandler()
    instance = ProcessInstance(operator="applicant1")

    node = _node(assignmentHandler=HANDLER_GLOBAL_CANDIDATE.replace(
        "GlobalCandidateHandler", "OperatorAssignmentHandler"))
    context = _context({"tf_nextNodeOperator": "wrong"}, node,
                       engine.resolve_default_actors, instance)
    assert await handler.handle(node, context) == ["applicant1"]

    node = _node(assignee="fixed", assignmentHandler=node.properties["assignmentHandler"])
    assert await handler.handle(node, context) == ["fixed"]

    node = _node(assignee="  ", assignmentHandler=node.properties["assignmentHandler"])
    assert await handler.handle(node, context) == ["applicant1"]


@pytest.mark.asyncio
async def test_same_as_assignee_missing_context_or_actors_returns_empty():
    handler = SameAsAssigneeCandidateHandler()
    node = _node(assignee="fixed")
    assert await handler.handle(node) == []
    assert await handler.handle(node, _context()) == []
    assert await handler.handle(_node(), _context(resolver=lambda *args: [])) == []


# ─── 旧 handle(model) 兼容与上下文适配 ────────────────────────────────────────

@pytest.mark.asyncio
async def test_legacy_candidate_handler_single_argument_remains_compatible():
    class Legacy(CandidateHandler):
        async def handle(self, node):
            return ["legacy"]

    class ContextAware(CandidateHandler):
        async def handle(self, node, context):
            return [context.operator]

    node = _node()
    context = _context(node=node)
    assert await invoke_candidate_handler(Legacy(), node, context) == ["legacy"]
    assert await invoke_candidate_handler(ContextAware(), node, context) == ["operator1"]


@pytest.mark.asyncio
async def test_adapter_does_not_retry_handler_body_type_error():
    calls = []

    class Broken(CandidateHandler):
        async def handle(self, node, context):
            calls.append(node.id)
            raise TypeError("handler body failed")

    with pytest.raises(TypeError, match="handler body failed"):
        await invoke_candidate_handler(Broken(), _node(), _context())
    assert calls == ["review"]


# ─── 元数据与运行时同源 ────────────────────────────────────────────────────────

def test_candidate_metadata_names_display_names_orders_and_runtime_registration():
    expected = [
        (HANDLER_GLOBAL_CANDIDATE, "指定用户和角色候选人", -9999),
        (HANDLER_POST_CANDIDATE, "指定岗位候选人", 120),
        (HANDLER_DEPT_LEADER_CANDIDATE, "指定部门负责人候选人", 130),
        (HANDLER_DEPT_MAIN_LEADER_CANDIDATE, "指定部门分管领导候选人", 140),
        (HANDLER_SAME_AS_ASSIGNEE_CANDIDATE, "与下一节点办理人一致候选人", 150),
        (HANDLER_FORM_FIELD_CANDIDATE, "表单字段候选人", 160),
    ]
    metas = MetaRegistry().list_handlers("CandidateHandler")
    assert [(m.className, m.displayName, m.order) for m in metas] == expected
    assert [(s.className, s.displayName, s.order) for s in BUILTIN_CANDIDATE_SPECS] == expected

    registry = HandlerRegistry()
    register_builtin_assignments(registry, None, _OrgProv(), post_prov=_PostProv())
    for meta in metas:
        handler = registry.resolve_candidate(meta.className)
        assert isinstance(handler, CandidateHandler), meta.className


@pytest.mark.asyncio
async def test_every_candidate_metadata_entry_resolves_and_executes():
    registry = HandlerRegistry()
    register_builtin_assignments(registry, None, _OrgProv(), post_prov=_PostProv())
    node = _node(
        candidateUsers="static", candidateGroups="R1",
        candidatePosts="P1", candidateDeptIds="D1",
    )

    async def same(*args):
        return ["same"]

    context = _context({"f_review": ["form", "form"]}, node, same)
    expected = {
        HANDLER_GLOBAL_CANDIDATE: ["static", "role1", "shared"],
        HANDLER_POST_CANDIDATE: ["post1", "shared"],
        HANDLER_DEPT_LEADER_CANDIDATE: ["leader1", "shared"],
        HANDLER_DEPT_MAIN_LEADER_CANDIDATE: ["boss1", "shared"],
        HANDLER_SAME_AS_ASSIGNEE_CANDIDATE: ["same"],
        HANDLER_FORM_FIELD_CANDIDATE: ["form"],
    }
    for name, ids in expected.items():
        handler = registry.resolve_candidate(name)
        assert await invoke_candidate_handler(handler, node, context) == ids, name


def test_candidate_handler_interface_and_builtin_handle_signatures():
    assert inspect.isabstract(CandidateHandler)
    assert len(BUILTIN_CANDIDATE_SPECS) == 6

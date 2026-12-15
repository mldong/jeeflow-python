"""issues/260 · candidatePage 六类候选、空结果回退与穿透回归。"""
import json

import pytest

from jeeflow import (
    HANDLER_DEPT_MAIN_LEADER_CANDIDATE, HANDLER_FORM_FIELD_CANDIDATE,
    HANDLER_POST_CANDIDATE, HANDLER_SAME_AS_ASSIGNEE_CANDIDATE,
    CandidateHandler, EngineExtensions, EngineImpl, HandlerRegistry,
    JeeflowFacade, MemoryRepository, OrgUserProvider,
    PostUserProvider, register_builtin_assignments,
)
from jeeflow.memory import MemoryExtRepository
from jeeflow.model import FlowEdge, FlowModel, FlowNode, ProcessDefine, UserInfo, parse_flow_model
from jeeflow.spi import IDGenerator


class _Gen(IDGenerator):
    def __init__(self):
        self.n = 260000

    def next_id(self):
        self.n += 1
        return self.n


class _OrgProv(OrgUserProvider):
    def __init__(self):
        self.role_calls = []

    async def find_by_role(self, role_code):
        self.role_calls.append(role_code)
        if role_code == "BAD":
            raise RuntimeError("bad role")
        return {
            "R1": ["role1", "shared"],
            "R2": ["shared", "role2"],
        }.get(role_code, [])

    async def find_dept_leaders(self, dept_id):
        if dept_id == "BAD":
            raise RuntimeError("bad dept")
        return {"D1": ["leader1"], "D2": ["leader2", "shared"]}.get(dept_id, [])

    async def find_dept_main_leaders(self, dept_id):
        if dept_id == "BAD":
            raise RuntimeError("bad dept")
        return {"D1": ["boss1"], "D2": ["boss2", "shared"]}.get(dept_id, [])


class _PostProv(PostUserProvider):
    def __init__(self):
        self.calls = []

    async def find_by_post(self, post_code):
        self.calls.append(post_code)
        if post_code == "BAD":
            raise RuntimeError("bad post")
        return {
            "P1": ["post1", "shared"],
            "P2": ["post2", "shared"],
        }.get(post_code, [])


class _UserProv:
    async def get_user(self, user_id):
        return UserInfo(userId=user_id, realName=f"用户-{user_id}", deptName="研发部")


def _flow(review_props=None, review_id="review", fork=False):
    review_props = dict(review_props or {})
    nodes = [
        {"id": "start", "type": "snaker:start", "properties": {}, "text": {"value": "开始"}},
        {"id": "apply", "type": "snaker:task",
         "properties": {"assignee": "applicant", "performType": 0}, "text": {"value": "发起"}},
        {"id": review_id, "type": "snaker:task", "properties": review_props,
         "text": {"value": "审核"}},
        {"id": "end", "type": "snaker:end", "properties": {}, "text": {"value": "结束"}},
    ]
    edges = [
        {"id": "e0", "sourceNodeId": "start", "targetNodeId": "apply", "properties": {}},
        {"id": "e2", "sourceNodeId": review_id, "targetNodeId": "end", "properties": {}},
    ]
    if fork:
        nodes.insert(2, {"id": "fork1", "type": "snaker:fork", "properties": {}, "text": {}})
        nodes.insert(3, {"id": "review2", "type": "snaker:task",
                         "properties": {"candidateUsers": "user2"}, "text": {"value": "审核2"}})
        nodes.insert(4, {"id": "join1", "type": "snaker:join", "properties": {}, "text": {}})
        edges = [
            {"id": "e0", "sourceNodeId": "start", "targetNodeId": "apply", "properties": {}},
            {"id": "e1", "sourceNodeId": "apply", "targetNodeId": "fork1", "properties": {}},
            {"id": "e1a", "sourceNodeId": "fork1", "targetNodeId": review_id, "properties": {}},
            {"id": "e1b", "sourceNodeId": "fork1", "targetNodeId": "review2", "properties": {}},
            {"id": "e2a", "sourceNodeId": review_id, "targetNodeId": "join1", "properties": {}},
            {"id": "e2b", "sourceNodeId": "review2", "targetNodeId": "join1", "properties": {}},
            {"id": "e3", "sourceNodeId": "join1", "targetNodeId": "end", "properties": {}},
        ]
    else:
        edges.insert(1, {"id": "e1", "sourceNodeId": "apply", "targetNodeId": review_id,
                         "properties": {}})
    return {
        "name": "i260-candidate-page", "displayName": "候选人页", "type": "approval",
        "nodes": nodes, "edges": edges,
    }


async def _setup(review_props=None, *, user_search=None, with_registry=True,
                 review_id="review", instance_vars=None, fork=False):
    repo = MemoryRepository()
    org = _OrgProv()
    post = _PostProv()
    user = _UserProv()
    registry = HandlerRegistry()
    if with_registry:
        register_builtin_assignments(registry, user, org, post_prov=post)
    engine = EngineImpl(repo, user, _Gen(), None)
    engine.set_extensions(EngineExtensions(registry=registry))
    facade = JeeflowFacade(
        engine, repo, MemoryExtRepository(), user_search=user_search, org_prov=org)
    content = json.dumps(_flow(review_props, review_id, fork), ensure_ascii=False)
    define = ProcessDefine(name="i260-candidate-page", displayName="候选人页",
                           type="approval", state=1, content=content)
    repo.add_define(define)
    inst = await engine.start_process_instance_by_id(
        define.id, "applicant1", dict(instance_vars or {}))
    doing = await repo.find_doing_tasks(inst.id)
    assert len(doing) == 1 and doing[0].taskName == "apply"
    return facade, doing[0].id, registry, org, post


async def _candidate_ids(facade, task_id, **args):
    result = await facade.flow("processTask/candidatePage", {"processTaskId": task_id, **args})
    assert result["code"] == 0, result
    return [row["id"] for row in result["data"]["rows"]]


@pytest.mark.asyncio
async def test_unconfigured_candidates_still_fall_back_to_user_search():
    calls = []

    def search(query):
        calls.append(query)
        return [{"id": "all-user", "realName": "全部用户"}], 1

    facade, task_id, *_ = await _setup({"assignee": "leader"}, user_search=search)
    assert await _candidate_ids(facade, task_id) == ["all-user"]
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_configured_but_empty_returns_empty_page_without_search_hook():
    facade, task_id, *_ = await _setup({"candidateUsers": "", "candidateGroups": "missing"})
    assert await _candidate_ids(facade, task_id) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("props", [
    {"candidatePosts": "missing"},
    {"candidateDeptIds": ["missing"]},
    {"candidateHandler": "custom.MissingCandidateHandler"},
])
async def test_each_configured_empty_source_never_falls_back(props):
    calls = []

    def search(query):
        calls.append(query)
        return [{"id": "all-user"}], 1

    facade, task_id, *_ = await _setup(props, user_search=search)
    assert await _candidate_ids(facade, task_id) == []
    assert calls == []


@pytest.mark.asyncio
async def test_users_roles_and_post_handler_union_in_java_order_with_dedup():
    calls = []

    def search(query):
        calls.append(query)
        return [{"id": "all-user"}], 1

    facade, task_id, _, org, post = await _setup({
        "candidateUsers": "user1,shared,user1",
        "candidateGroups": ["R1", "R2"],
        "candidateHandler": HANDLER_POST_CANDIDATE,
        "candidatePosts": ["P1", "P2", "P1"],
    }, user_search=search)
    assert await _candidate_ids(facade, task_id) == [
        "post1", "shared", "post2", "user1", "role1", "role2",
    ]
    assert post.calls == ["P1", "P2"]
    assert org.role_calls == ["R1", "R2"]
    assert calls == []


@pytest.mark.asyncio
async def test_single_role_failure_does_not_discard_other_sources():
    facade, task_id, _, org, _ = await _setup({
        "candidateUsers": "static", "candidateGroups": ["BAD", "R1"],
    })
    assert await _candidate_ids(facade, task_id) == ["static", "role1", "shared"]
    assert org.role_calls == ["BAD", "R1"]


@pytest.mark.asyncio
async def test_department_main_leaders_and_single_department_failure():
    facade, task_id, *_ = await _setup({
        "candidateHandler": HANDLER_DEPT_MAIN_LEADER_CANDIDATE,
        "candidateDeptIds": "D1,BAD,D2,D1",
    })
    assert await _candidate_ids(facade, task_id) == ["boss1", "boss2", "shared"]


@pytest.mark.asyncio
async def test_same_as_assignee_uses_default_actors_and_ignores_tf_next_node_operator():
    facade, task_id, *_ = await _setup({
        "candidateHandler": HANDLER_SAME_AS_ASSIGNEE_CANDIDATE,
        "assignee": "applicant,leader",
    }, instance_vars={"leader": ["u1", "u2"]})
    assert await _candidate_ids(
        facade, task_id, operator="current", tf_nextNodeOperator="wrong") == [
            "applicant1", "u1", "u2",
        ]


@pytest.mark.asyncio
async def test_same_as_assignee_reuses_assignment_handler_chain():
    assignment = "com.mldong.jeeflow.interceptor.impl.OperatorAssignmentHandler"
    facade, task_id, *_ = await _setup({
        "candidateHandler": HANDLER_SAME_AS_ASSIGNEE_CANDIDATE,
        "assignmentHandler": assignment,
    })
    assert await _candidate_ids(facade, task_id, tf_nextNodeOperator="wrong") == ["applicant1"]


@pytest.mark.asyncio
async def test_same_as_assignee_without_actor_configuration_is_empty_not_all_users():
    facade, task_id, *_ = await _setup({"candidateHandler": HANDLER_SAME_AS_ASSIGNEE_CANDIDATE})
    assert await _candidate_ids(facade, task_id) == []


@pytest.mark.asyncio
async def test_form_field_handler_uses_merged_instance_and_request_args():
    facade, task_id, *_ = await _setup({
        "candidateHandler": HANDLER_FORM_FIELD_CANDIDATE,
    }, review_id="review_01", instance_vars={"f_review": ["instance"]})
    assert await _candidate_ids(facade, task_id, f_review=["request1,request2", "request1,request2"]) == [
        "request1,request2",
    ]


@pytest.mark.asyncio
async def test_zero_candidate_user_is_legal_and_row_keys_stay_compatible():
    facade, task_id, *_ = await _setup({"candidateUsers": 0})
    result = await facade.flow("processTask/candidatePage", {"processTaskId": task_id})
    assert result["data"]["rows"] == [{
        "id": "0", "realName": "用户-0", "userId": "0", "deptName": "研发部",
    }]


@pytest.mark.asyncio
async def test_legacy_global_candidate_handler_unions_with_inline_users():
    class Legacy(CandidateHandler):
        async def handle(self, node):
            return ["legacy", "user1"]

    facade, task_id, registry, *_ = await _setup({"candidateUsers": "user1"})
    registry.register_candidate("custom.LegacyCandidateHandler", Legacy(), is_global=True)
    assert await _candidate_ids(facade, task_id) == ["legacy", "user1"]


@pytest.mark.asyncio
async def test_fork_successors_are_unioned_and_deduped():
    facade, task_id, *_ = await _setup(
        {"candidateUsers": "user1,shared"}, fork=True)
    assert await _candidate_ids(facade, task_id) == ["user1", "shared", "user2"]


@pytest.mark.asyncio
async def test_one_empty_configured_fork_branch_suppresses_global_user_fallback():
    calls = []

    def search(query):
        calls.append(query)
        return [{"id": "all-user"}], 1

    facade, task_id, *_ = await _setup({"candidateUsers": ""}, fork=True, user_search=search)
    assert await _candidate_ids(facade, task_id) == ["user2"]
    assert calls == []


def test_next_task_nodes_penetrates_decision_join_and_fork_without_drilling_past_tasks():
    nodes = [
        FlowNode(id="apply", type="snaker:task"),
        FlowNode(id="decision", type="snaker:decision"),
        FlowNode(id="fork", type="snaker:fork"),
        FlowNode(id="join", type="snaker:join"),
        FlowNode(id="reviewA", type="snaker:task"),
        FlowNode(id="reviewB", type="snaker:task"),
        FlowNode(id="after", type="snaker:task"),
    ]
    edges = [
        FlowEdge(id="1", sourceNodeId="apply", targetNodeId="decision"),
        FlowEdge(id="2", sourceNodeId="decision", targetNodeId="fork"),
        FlowEdge(id="3", sourceNodeId="fork", targetNodeId="reviewA"),
        FlowEdge(id="4", sourceNodeId="fork", targetNodeId="join"),
        FlowEdge(id="5", sourceNodeId="join", targetNodeId="reviewB"),
        FlowEdge(id="6", sourceNodeId="reviewA", targetNodeId="after"),
    ]
    flow = parse_flow_model({
        "name": "walk", "nodes": [
            {"id": node.id, "type": node.type, "properties": {}} for node in nodes
        ],
        "edges": [
            {"id": edge.id, "sourceNodeId": edge.sourceNodeId,
             "targetNodeId": edge.targetNodeId, "properties": {}} for edge in edges
        ],
    })
    assert [node.id for node in JeeflowFacade._next_task_nodes(flow, "apply")] == [
        "reviewA", "reviewB",
    ]
    assert isinstance(flow, FlowModel)


@pytest.mark.asyncio
async def test_candidate_branch_repaginates_and_filters_keywords():
    users = ",".join(f"u{i}" for i in range(1, 14))
    facade, task_id, *_ = await _setup({"candidateUsers": users})

    fetched = await facade.flow("processTask/candidatePage", {
        "processTaskId": task_id, "pageNum": 2, "pageSize": 5,
    })
    data = fetched["data"]
    assert (data["pageNum"], data["pageSize"], data["recordCount"], data["totalPage"]) == (2, 5, 13, 3)
    assert [row["id"] for row in data["rows"]] == ["u6", "u7", "u8", "u9", "u10"]

    filtered = await facade.flow("processTask/candidatePage", {
        "processTaskId": task_id, "keywords": "U1", "pageNum": 2, "pageSize": 2,
    })
    data = filtered["data"]
    assert (data["pageNum"], data["pageSize"], data["recordCount"], data["totalPage"]) == (2, 2, 5, 3)
    assert [row["id"] for row in data["rows"]] == ["u11", "u12"]

    legacy = await facade.flow("processTask/candidatePage", {
        "processTaskId": task_id, "m_LIKE_realName": "u1",
    })
    assert legacy["data"]["recordCount"] == 13

    empty_facade, empty_task_id, *_ = await _setup({
        "candidateUsers": "", "candidateGroups": "missing",
    })
    empty = await empty_facade.flow("processTask/candidatePage", {
        "processTaskId": empty_task_id, "pageNum": 2, "pageSize": 5,
    })
    data = empty["data"]
    assert (data["pageNum"], data["pageSize"], data["recordCount"], data["totalPage"]) == (2, 5, 0, 0)
    assert data["rows"] == []

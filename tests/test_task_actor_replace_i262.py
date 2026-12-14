"""issues/262 离线单测：`_replace_task_actors` 不得在二级索引上无条件 DELETE。

钉三件事：
1) 无既有参与者行时**一条 DELETE 都不发**（旧形状无条件发，零匹配也在 RR 下留 gap 锁）；
2) 有行时按主键 `id IN (...)` 删，不再出现 `WHERE process_task_id = ?` 那种二级索引删；
3) 占位符风格随适配器转换（`%s` 栈的 IN 列表不能漏转）。

变异自证：把 base.py 还原成旧形状，本文件第 1、2 腿必红（见 issue §2 复现工装）。
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from jeeflow.repository.base import JdbcRepository


class _FakeConn:
    """记录每条被下发的 SQL 与参数；fetchall 按预设行回。"""

    def __init__(self, rows=()):
        self.rows = list(rows)
        self.calls = []

    async def fetchall(self, sql, args=None):
        self.calls.append(("SELECT", sql, tuple(args or ())))
        return self.rows

    async def execute(self, sql, args=None):
        self.calls.append(("EXEC", sql, tuple(args or ())))
        return len(self.rows)

    def sqls(self, kind=None):
        return [c[1] for c in self.calls if kind is None or c[0] == kind]

    def deletes(self):
        return [s for s in self.sqls("EXEC") if s.strip().upper().startswith("DELETE")]


class _FakeAdapter:
    def __init__(self, placeholder="?"):
        self.placeholder = placeholder

    async def acquire(self):
        raise AssertionError("本单测直接传 conn，不应走连接池")

    async def release(self, conn):
        pass


class _SeqID:
    def __init__(self, start=1000):
        self.n = start

    def next_id(self):
        self.n += 1
        return self.n


def _repo(placeholder="?"):
    return JdbcRepository(_FakeAdapter(placeholder), _SeqID())


@pytest.mark.asyncio
async def test_no_existing_rows_issues_no_delete_at_all():
    conn = _FakeConn(rows=[])
    await _repo()._replace_task_actors(conn, 4242, ["u1", "u2"])
    assert conn.deletes() == [], f"零既有行仍发了 DELETE ⇒ 会取 gap 锁: {conn.deletes()}"
    ins = [s for s in conn.sqls("EXEC") if "INSERT" in s.upper()]
    assert len(ins) == 2, f"两条参与者应各发一条 INSERT，实得 {len(ins)}"


@pytest.mark.asyncio
async def test_existing_rows_delete_by_primary_key_not_secondary_index():
    conn = _FakeConn(rows=[(11,), (12,), (13,)])
    await _repo()._replace_task_actors(conn, 4242, ["u1"])
    dels = conn.deletes()
    assert len(dels) == 1, f"有 3 行既有参与者应恰好发 1 条 DELETE，实得 {len(dels)}"
    d = dels[0]
    assert "id IN" in d, f"DELETE 必须按主键收敛，实得: {d}"
    assert "WHERE process_task_id = ?" not in d, (
        f"二级索引上的整段删除会留 gap 锁（issues/262 根因），实得: {d}")
    # 参数只能是主键 id，不能是 task_id
    args = [c[2] for c in conn.calls if c[0] == "EXEC" and "DELETE" in c[1].upper()]
    assert args == [(11, 12, 13)], f"DELETE 入参应为查到的主键，实得 {args}"


@pytest.mark.asyncio
async def test_select_is_plain_consistent_read():
    conn = _FakeConn(rows=[])
    await _repo()._replace_task_actors(conn, 4242, [])
    sel = [s for s in conn.sqls("SELECT") if "wf_process_task_actor" in s]
    assert len(sel) == 1
    assert "FOR UPDATE" not in sel[0].upper(), "加锁读会自己造出等待，违背本修法初衷"


@pytest.mark.asyncio
async def test_placeholder_style_applies_to_in_list():
    conn = _FakeConn(rows=[(7,), (8,)])
    await _repo(placeholder="%s")._replace_task_actors(conn, 4242, ["u1"])
    d = conn.deletes()[0]
    assert d.count("%s") == 2, f"%s 栈的 IN 列表须转两个占位符，实得: {d}"
    assert "?" not in d, f"不应残留未转换的 `?`：{d}"


@pytest.mark.asyncio
async def test_empty_actors_with_existing_rows_still_clears():
    """覆写语义不变：新集合为空也要把既有行删干净（只是改成按主键删）。"""
    conn = _FakeConn(rows=[(5,)])
    await _repo()._replace_task_actors(conn, 4242, [])
    assert len(conn.deletes()) == 1 and "id IN" in conn.deletes()[0]

"""issues/262 真库并发腿：并发事务覆写任务参与者不得撞 MySQL 1213 死锁。

无 MySQL 可达即 skip（沿用 `tests/jdbc_test.py` 的 env 约定）。

⚠ 前提：必须把 `save_task` 包进 `with_tx`。仓储在 `_conn()` 无绑定事务时走池连接的
autocommit，DELETE 发完即提交、gap 锁当场释放，**测不出本案**（假绿）。生产路径
`startAndExecute` 正是跑在事务模板里，本腿照那个形状打。

判据：并发 N 笔各自新建 task + 2 名参与者，断言 1213 计数为 0 且 N 笔全部落库。
变异自证：把 `base.py` 还原成旧形状，本腿应红（见 issue §2 读数）。
"""
import asyncio
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

pymysql = pytest.importorskip("pymysql")
aiomysql = pytest.importorskip("aiomysql")

from jeeflow.model import ProcessTask, TaskState
from jeeflow.repository import JdbcRepository, MySqlAdapter, TsIDGenerator

_DB_HOST = os.environ.get("JEFFLOW_DB_HOST", "192.168.1.160")
_DB_PORT = int(os.environ.get("JEFFLOW_DB_PORT", "3306"))
_DB_USER = os.environ.get("JEFFLOW_DB_USER", "root")
_DB_PWD = os.environ.get("JEFFLOW_DB_PWD", "8Eli#gr#AUk")
_DB_NAME = os.environ.get("JEFFLOW_DB_NAME", "jeeflow")

SCHEMA_SQL = os.path.join(os.path.dirname(__file__), "schema", "schema-mysql.sql")
CONCURRENCY = 24


def _reachable() -> bool:
    try:
        c = pymysql.connect(host=_DB_HOST, port=_DB_PORT, user=_DB_USER, password=_DB_PWD,
                            charset="utf8mb4", connect_timeout=4, autocommit=True)
        c.close()
        return True
    except Exception:
        return False


def _ensure_schema() -> None:
    """幂等建表（schema 文件本身是 CREATE TABLE IF NOT EXISTS）。"""
    conn = pymysql.connect(host=_DB_HOST, port=_DB_PORT, user=_DB_USER, password=_DB_PWD,
                           db=_DB_NAME, charset="utf8mb4", connect_timeout=8, autocommit=True)
    try:
        with open(SCHEMA_SQL, encoding="utf-8") as f:
            body = f.read()
        stmt = []
        for line in body.splitlines():
            line = line.split("--", 1)[0].strip()
            if not line:
                continue
            stmt.append(line)
            if line.endswith(";"):
                cur_sql = " ".join(stmt).strip()[:-1].strip()
                if cur_sql:
                    with conn.cursor() as c:
                        c.execute(cur_sql)
                stmt = []
    finally:
        conn.close()


def _cleanup(task_ids) -> None:
    conn = pymysql.connect(host=_DB_HOST, port=_DB_PORT, user=_DB_USER, password=_DB_PWD,
                           db=_DB_NAME, charset="utf8mb4", connect_timeout=8, autocommit=True)
    try:
        with conn.cursor() as c:
            for tid in task_ids:
                c.execute("DELETE FROM wf_process_task_actor WHERE process_task_id = %s", (tid,))
                c.execute("DELETE FROM wf_process_task WHERE id = %s", (tid,))
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_concurrent_actor_replace_does_not_deadlock():
    if not _reachable():
        pytest.skip(f"MySQL 不可达：{_DB_HOST}:{_DB_PORT}")
    _ensure_schema()

    gen = TsIDGenerator()
    pool = await aiomysql.create_pool(host=_DB_HOST, port=_DB_PORT, user=_DB_USER,
                                      password=_DB_PWD, db=_DB_NAME, charset="utf8mb4",
                                      autocommit=True, minsize=1, maxsize=CONCURRENCY)
    repo = JdbcRepository(MySqlAdapter(pool), gen)
    task_ids = [gen.next_id() for _ in range(CONCURRENCY)]
    errs = []

    async def one(tid):
        task = ProcessTask(
            id=tid, processInstanceId=tid, taskName="i262-%d" % tid, displayName="i262",
            taskType=0, performType=0, taskState=TaskState.DOING,
            actorIds=["i262-a", "i262-b"], createTime=datetime.now(), createUser="i262",
            updateTime=datetime.now(), updateUser="i262")
        try:
            await repo.with_tx(lambda: repo.save_task(task))
        except Exception as exc:
            errs.append(exc)

    try:
        await asyncio.gather(*(one(t) for t in task_ids))
        deadlocks = [e for e in errs if getattr(e, "args", ()) and e.args[0] == 1213]
        other = [e for e in errs if e not in deadlocks]
        assert not deadlocks, (
            "并发覆写参与者撞出 %d 笔 1213 死锁（issues/262 未修）；首条：%r"
            % (len(deadlocks), deadlocks[0]))
        assert not other, "并发腿出现非死锁异常：%r" % (other[:3],)

        conn = pymysql.connect(host=_DB_HOST, port=_DB_PORT, user=_DB_USER, password=_DB_PWD,
                               db=_DB_NAME, charset="utf8mb4", connect_timeout=8, autocommit=True)
        try:
            with conn.cursor() as c:
                marks = ",".join(["%s"] * len(task_ids))
                c.execute("SELECT COUNT(*) FROM wf_process_task WHERE id IN (%s)" % marks,
                          tuple(task_ids))
                n_task = c.fetchone()[0]
                c.execute("SELECT COUNT(*) FROM wf_process_task_actor WHERE process_task_id IN (%s)"
                          % marks, tuple(task_ids))
                n_actor = c.fetchone()[0]
        finally:
            conn.close()
        assert n_task == CONCURRENCY, "任务落库数应为 %d，实得 %d" % (CONCURRENCY, n_task)
        assert n_actor == CONCURRENCY * 2, (
            "参与者应各 2 行共 %d 行，实得 %d（半提交＝事务边界被破坏）"
            % (CONCURRENCY * 2, n_actor))
    finally:
        pool.close()
        await pool.wait_closed()
        _cleanup(task_ids)

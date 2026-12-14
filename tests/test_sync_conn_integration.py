"""同步连接真库集成腿（可选）：无 MySQL 可达即 skip。

env 沿用 `tests/jdbc_test.py` 约定：JEFFLOW_DB_HOST / JEFFLOW_DB_PORT / JEFFLOW_DB_USER /
JEFFLOW_DB_PWD，库默认 `jeeflow`（只发 SELECT CONNECTION_ID / KILL，不需要建表）。

三腿：
1) SyncConnection 自愈：SELECT CONNECTION_ID → 另一连接 KILL → 再 execute 自动重连并重放；
2) 池借出探活：池内连接被 KILL → MySqlAdapter.acquire 的 ping(reconnect=True) 自愈；
3) 槽位回收：conn.close() → pool.release → 再 acquire（acquire 失败路径依赖该操作序列）。
"""
import asyncio
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

pymysql = pytest.importorskip("pymysql")
aiomysql = pytest.importorskip("aiomysql")

from jeeflow.repository.sync import SyncConnProvider, SyncConnection
from jeeflow.repository.mysql import MySqlAdapter

_DB_HOST = os.environ.get("JEFFLOW_DB_HOST", "192.168.1.160")
_DB_PORT = int(os.environ.get("JEFFLOW_DB_PORT", "3306"))
_DB_USER = os.environ.get("JEFFLOW_DB_USER", "root")
_DB_PWD = os.environ.get("JEFFLOW_DB_PWD", "8Eli#gr#AUk")
_DB_NAME = os.environ.get("JEFFLOW_DB_NAME", "jeeflow")


def _kw() -> dict:
    return dict(host=_DB_HOST, port=_DB_PORT, user=_DB_USER, password=_DB_PWD,
                db=_DB_NAME, charset="utf8mb4", autocommit=True, connect_timeout=5)


def _kill(conn_id: int) -> None:
    killer = pymysql.connect(**_kw())
    try:
        killer.cursor().execute(f"KILL {int(conn_id)}")
    finally:
        killer.close()


@pytest.fixture(scope="module")
def db_up():
    try:
        conn = pymysql.connect(**_kw())
    except Exception as exc:  # 无库环境：整组跳过
        pytest.skip(f"MySQL 不可达，跳过集成腿：{exc}")
    conn.close()
    return True


def test_sync_connection_reconnects_after_kill(db_up):
    provider = SyncConnProvider(_kw())  # 默认 60s 节流：KILL 后 execute 打旧连接，走 2013 重试
    conn = SyncConnection(provider)
    try:
        cur = conn.cursor()
        cur.execute("SELECT CONNECTION_ID()")
        old_id = cur.fetchone()[0]

        _kill(old_id)
        time.sleep(0.2)

        cur.execute("SELECT CONNECTION_ID()")  # 断连码 → 重建 → 重放
        new_id = cur.fetchone()[0]
        assert new_id != old_id
    finally:
        provider.close()


async def _async_conn_id(conn) -> int:
    async with conn._conn.cursor() as cur:
        await cur.execute("SELECT CONNECTION_ID()")
        row = await cur.fetchone()
    return int(row[0])


@pytest.mark.asyncio
async def test_adapter_acquire_ping_after_pool_conn_killed(db_up):
    pool = await aiomysql.create_pool(**_kw(), minsize=1, maxsize=1, pool_recycle=1800)
    adapter = MySqlAdapter(pool)
    try:
        conn = await adapter.acquire()
        old_id = await _async_conn_id(conn)
        await adapter.release(conn)

        _kill(old_id)
        await asyncio.sleep(0.2)

        conn2 = await asyncio.wait_for(adapter.acquire(), timeout=5)
        new_id = await _async_conn_id(conn2)
        assert new_id != old_id
        await adapter.release(conn2)
    finally:
        pool.close()
        await pool.wait_closed()


@pytest.mark.asyncio
async def test_pool_slot_recovered_after_close_release(db_up):
    pool = await aiomysql.create_pool(**_kw(), minsize=1, maxsize=1, pool_recycle=1800)
    adapter = MySqlAdapter(pool)
    try:
        conn = await adapter.acquire()
        conn._conn.close()          # 模拟 acquire 探活失败路径上的"关闭后归还"
        await adapter.release(conn)
        conn2 = await asyncio.wait_for(adapter.acquire(), timeout=5)  # 槽位未泄漏
        assert await _async_conn_id(conn2) > 0
        await adapter.release(conn2)
    finally:
        pool.close()
        await pool.wait_closed()

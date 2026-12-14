"""同步连接门面单测：断连重建、线程隔离、autocommit 保持、非断连不重试、ping 节流。

全部用假连接/假池，不连真库（pymysql/aiomysql 都不 import）。
"""
import sys
import os
import threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from jeeflow.repository import sync as sync_mod
from jeeflow.repository.sync import SyncConnProvider, SyncConnection
from jeeflow.repository.mysql import MySqlAdapter


class FakeOpError(Exception):
    """形如 pymysql.err.OperationalError：args[0] 即错误码。"""


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.closed = False
        self.lastrowid = 0
        self.description = (("id",),)

    def execute(self, sql, params=None):
        if self.conn.dead:
            self.conn.dead = False
            self.conn.broken = True
            raise FakeOpError(2013, "Lost connection to MySQL server during query")
        if self.conn.broken:
            raise FakeOpError(0, "")
        self.conn.executed.append((sql, params))
        self.lastrowid = 42
        return 1

    def fetchone(self):
        return (1,)

    def fetchall(self):
        return [(1,)]

    def close(self):
        self.closed = True


class FakeConn:
    def __init__(self, kwargs=None):
        self.kwargs = dict(kwargs or {})
        self.dead = False
        self.broken = False
        self.pings = 0
        self.closed = False
        self.committed = 0
        self.rolled_back = 0
        self.executed = []
        self.cursors = []

    def ping(self, reconnect=True):
        self.pings += 1
        if self.broken and not reconnect:
            raise FakeOpError(2006, "MySQL server has gone away")
        if self.broken and reconnect:
            self.broken = False

    def cursor(self, *args, **kwargs):
        cur = FakeCursor(self)
        self.cursors.append(cur)
        return cur

    def commit(self):
        self.committed += 1

    def rollback(self):
        self.rolled_back += 1

    def close(self):
        self.closed = True


def _provider(ping_interval=60.0, **kwargs):
    created = []

    def connect(**kw):
        conn = FakeConn(kw)
        created.append(conn)
        return conn

    kw_all = dict(host="h", autocommit=True)
    kw_all.update(kwargs)
    return SyncConnProvider(kw_all, connect=connect, ping_interval=ping_interval), created


# ── 断连重建与重放 ──────────────────────────────────────────────────────────

def test_execute_reconnects_and_replays_once():
    provider, created = _provider()
    conn = provider.get()
    cur = SyncConnection(provider).cursor()
    conn.dead = True  # 模拟服务端回收

    assert cur.execute("SELECT 1") == 1  # 首次 2013 → 重连 → 重放成功
    assert len(created) == 2
    assert created[0].closed is True      # 死连接被丢弃
    assert created[0].cursors[0].closed is True  # 死连接上的旧游标被显式关闭
    assert created[1].executed == [("SELECT 1", None)]  # 重放发生在新连接
    assert cur.lastrowid == 42            # 属性访问指向重放后的新游标


def test_retry_only_once():
    created = []

    def connect(**kw):
        conn = FakeConn(kw)

        class _DeadCursor(FakeCursor):
            def execute(self, sql, params=None):
                raise FakeOpError(2013, "lost")

        conn.cursor = lambda *a, **k: _DeadCursor(conn)
        created.append(conn)
        return conn

    provider = SyncConnProvider({"autocommit": True}, connect=connect)
    cur = SyncConnection(provider).cursor()
    with pytest.raises(FakeOpError):
        cur.execute("SELECT 1")
    assert len(created) == 2  # 首连 + 重连一次，没有第三次


def test_non_disconnect_error_not_retried():
    provider, created = _provider()
    conn = provider.get()

    class _BadCursor(FakeCursor):
        def execute(self, sql, params=None):
            raise ValueError("syntax error")

    conn.cursor = lambda *a, **k: _BadCursor(conn)
    cur = SyncConnection(provider).cursor()
    with pytest.raises(ValueError):
        cur.execute("SELECT 1")
    assert len(created) == 1  # 无重连


# ── 线程隔离 ────────────────────────────────────────────────────────────────

def test_thread_isolation():
    provider, created = _provider()
    seen = {}

    def worker():
        seen[threading.get_ident()] = provider.get()

    t1 = threading.Thread(target=worker)
    t2 = threading.Thread(target=worker)
    t1.start(); t2.start(); t1.join(); t2.join()

    conns = list(seen.values())
    assert len(conns) == 2
    assert conns[0] is not conns[1]
    assert len(created) == 2
    provider.close()
    assert all(c.closed for c in conns)  # close() 关掉所有线程的连接


# ── autocommit 保持 ─────────────────────────────────────────────────────────

def test_autocommit_preserved_across_reconnect():
    provider, created = _provider(autocommit=True)
    conn = provider.get()
    conn.dead = True
    SyncConnection(provider).cursor().execute("SELECT 1")

    assert len(created) == 2
    assert created[0].kwargs.get("autocommit") is True
    assert created[1].kwargs.get("autocommit") is True  # 重连按同一份 kwargs 恢复


def test_commit_rollback_delegate():
    provider, created = _provider()
    conn = SyncConnection(provider)
    conn.commit()
    conn.rollback()
    assert created[0].committed == 1
    assert created[0].rolled_back == 1
    assert hasattr(conn, "execute") is False  # 保持 DB-API 形状，writer 走 cursor 路径


def test_closed_property_never_creates_conn():
    provider, created = _provider()
    conn = SyncConnection(provider)
    assert conn.closed is True          # 本线程尚无连接 ⇒ 视为已关闭
    assert len(created) == 0            # 只读属性绝不建连
    provider.get()
    assert conn.closed is False
    provider.current().closed = True
    assert conn.closed is True
    provider.close()
    assert conn.closed is True


# ── ping 节流 ───────────────────────────────────────────────────────────────

def test_ping_throttled(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(sync_mod.time, "monotonic", lambda: clock[0])
    provider, created = _provider(ping_interval=60.0)
    provider.get()          # 首次：建连，不 ping
    clock[0] += 30
    provider.get()          # 节流窗口内：不 ping
    assert created[0].pings == 0
    clock[0] += 31
    provider.get()          # 超过 60s：ping 一次
    assert created[0].pings == 1
    clock[0] += 5
    provider.get()          # 再次节流
    assert created[0].pings == 1


def test_ping_failure_rebuilds():
    provider, created = _provider(ping_interval=0.0)

    class _BadPing(FakeConn):
        def ping(self, reconnect=True):
            raise RuntimeError("boom")

    provider._connect = lambda **kw: _BadPing(kw)
    conn1 = provider.get()
    conn2 = provider.get()  # ping 异常 → 重建
    assert conn1 is not conn2
    assert conn1.closed is True


# ── MySqlAdapter 加固 ───────────────────────────────────────────────────────

class FakePool:
    def __init__(self, conns):
        self._conns = list(conns)
        self.acquires = 0
        self.released = []

    async def acquire(self):
        self.acquires += 1
        return self._conns.pop(0)

    async def release(self, conn):
        self.released.append(conn)


class FakeAsyncConn:
    def __init__(self, ping_errors=()):
        self.closed = False
        self.pings = 0
        self._ping_errors = list(ping_errors)

    async def ping(self, reconnect=True):
        self.pings += 1
        if self._ping_errors:
            raise self._ping_errors.pop(0)

    def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_adapter_acquire_ping_retry_once():
    dead = FakeAsyncConn(ping_errors=[FakeOpError(2013, "lost")])
    alive = FakeAsyncConn()
    pool = FakePool([dead, alive])
    adapter = MySqlAdapter(pool)

    conn = await adapter.acquire()
    assert conn._conn is alive
    assert dead.closed is True and pool.released == [dead]
    assert pool.acquires == 2


@pytest.mark.asyncio
async def test_adapter_acquire_non_disconnect_raises():
    bad = FakeAsyncConn(ping_errors=[ValueError("weird")])
    pool = FakePool([bad, FakeAsyncConn()])
    adapter = MySqlAdapter(pool)

    with pytest.raises(ValueError):
        await adapter.acquire()
    assert bad.closed is True and pool.acquires == 1


@pytest.mark.asyncio
async def test_adapter_release_closed_conn():
    inner = FakeAsyncConn()
    inner.closed = True
    pool = FakePool([inner])
    adapter = MySqlAdapter(pool)
    conn = await adapter.acquire()
    await adapter.release(conn)
    assert pool.released == [inner]

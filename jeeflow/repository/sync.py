"""同步（pymysql）长连接门面——线程本地 ＋ 断连自愈。

用途：给集成壳提供 DB-API 兼容的同步连接（persist 写腿 / bizData 元数据读 /
选人搜索 / 时限动作兜底共用同一条逻辑连接）。两条语义：

- **线程本地**：每个线程各持一条连接（pymysql 连接非线程安全——事件循环线程
  与 executor 线程不得共享），``close()`` 关闭本 provider 建过的全部连接。
- **断连自愈**：``get()`` 按 ``ping_interval``（默认 60s）节流 ``ping(reconnect=True)``；
  执行 SQL 若命中断连码（0/2006/2013/2014），门面重建连接并把该条语句**重放一次**，
  其余异常原样抛出。重放是 at-least-once 语义：写腿主键由应用生成，重复插入会以
  1062 撞键而非双写。

``autocommit`` 等连接参数由 ``conn_kwargs`` 原样传给 ``pymysql.connect``，重连后按
同一份 kwargs 恢复（R9 快照语义：读侧必须逐条新快照）。本模块不顶层 import pymysql
（裸装无 mysql 驱动时导入本模块不炸，用到才建连）。
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Optional

__all__ = ["DISCONNECT_CODES", "is_disconnect_error", "SyncConnProvider", "SyncConnection"]

# pymysql：0=InterfaceError（连接已关/包序错），2006/2013=服务端断开，2014=命令不同步
DISCONNECT_CODES = (0, 2006, 2013, 2014)


def is_disconnect_error(exc: BaseException) -> bool:
    """按异常 args[0] 判定是否断连码（不依赖 pymysql 异常类，便于假连接测试）。"""
    args = getattr(exc, "args", None) or ()
    return bool(args) and args[0] in DISCONNECT_CODES


class SyncConnProvider:
    """线程本地 pymysql 长连接；取用前按节流 ping，断连码自动重建。"""

    def __init__(self, conn_kwargs: dict,
                 connect: Optional[Callable[..., Any]] = None,
                 ping_interval: float = 60.0):
        self._kwargs = dict(conn_kwargs)
        self._connect = connect
        self._ping_interval = ping_interval
        self._local = threading.local()
        self._lock = threading.Lock()
        self._all: set = set()

    def _new(self):
        connect = self._connect
        if connect is None:
            import pymysql

            connect = pymysql.connect
        conn = connect(**self._kwargs)
        with self._lock:
            self._all.add(conn)
        return conn

    def current(self):
        """当前线程已建连接（不存在返回 None，绝不建连）。"""
        return getattr(self._local, "conn", None)

    def get(self):
        """当前线程连接；距上次 ping 超过 ping_interval 才真探活（每次一条 COM_PING）。"""
        conn = self.current()
        now = time.monotonic()
        if conn is None:
            conn = self._local.conn = self._new()
            self._local.last_ping = now
            return conn
        if now - getattr(self._local, "last_ping", 0.0) < self._ping_interval:
            return conn
        try:
            conn.ping(reconnect=True)
            self._local.last_ping = now
        except Exception:
            self._discard(conn)
            conn = self._local.conn = self._new()
            self._local.last_ping = now
        return conn

    def reconnect(self):
        """丢弃当前线程连接并重建（连接参数由 conn_kwargs 恢复）。"""
        old = self.current()
        if old is not None:
            self._discard(old)
        self._local.conn = self._new()
        self._local.last_ping = time.monotonic()

    def close(self):
        with self._lock:
            conns = list(self._all)
            self._all.clear()
        for conn in conns:
            self._safe_close(conn)
        self._local.conn = None
        self._local.last_ping = 0.0

    def _discard(self, conn):
        with self._lock:
            self._all.discard(conn)
        self._safe_close(conn)

    @staticmethod
    def _safe_close(conn):
        try:
            conn.close()
        except Exception:
            pass


class SyncConnection:
    """DB-API 门面：cursor/commit/rollback/close 代理到当前线程连接，其余属性透传。"""

    def __init__(self, provider: SyncConnProvider):
        self._provider = provider

    def cursor(self, *args, **kwargs):
        return _RetryCursor(self._provider, *args, **kwargs)

    def commit(self):
        # autocommit=True 时 pymysql 的 commit 为空操作（R9：写路径语义不变）
        return self._provider.get().commit()

    def rollback(self):
        return self._provider.get().rollback()

    def ping(self, reconnect: bool = True):
        return self._provider.get().ping(reconnect=reconnect)

    def close(self):
        self._provider.close()

    @property
    def closed(self) -> bool:
        """当前线程连接的存活态（只读；本线程尚无连接即视为已关闭，绝不建连）。"""
        conn = self._provider.current()
        if conn is None:
            return True
        if hasattr(conn, "closed"):  # aiomysql 风格
            return bool(conn.closed)
        return not getattr(conn, "open", False)  # pymysql 用 open 标志

    def __getattr__(self, name):
        # 裸抛：__getattr__ 的 AttributeError 不是契约文案载体（引擎异常载体普查钉只认 Call 形）
        if name.startswith("_"):
            raise AttributeError
        return getattr(self._provider.get(), name)


class _RetryCursor:
    """DB-API 游标代理：execute 命中断连码时重建连接并重放一次。

    游标按需懒建于 ``provider.get()``（当前线程连接）；重连后旧游标作废，
    换新连接的游标重放，后续 lastrowid/description/fetch* 都读新游标。
    """

    def __init__(self, provider: SyncConnProvider, *args, **kwargs):
        self._provider = provider
        self._args = args
        self._kwargs = kwargs
        self._cur = None

    def _open(self):
        self._cur = self._provider.get().cursor(*self._args, **self._kwargs)
        return self._cur

    def execute(self, sql, params=None):
        cur = self._cur if self._cur is not None else self._open()
        try:
            return cur.execute(sql) if params is None else cur.execute(sql, params)
        except Exception as exc:
            if not is_disconnect_error(exc):
                raise
            self.close()  # 旧游标挂在死连接上，重连前显式作废
            self._provider.reconnect()
            cur = self._open()
            return cur.execute(sql) if params is None else cur.execute(sql, params)

    def close(self):
        cur, self._cur = self._cur, None
        if cur is not None:
            cur.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __getattr__(self, name):
        # 懒建游标：lastrowid/description/fetch* 等只在执行后访问，按需向当前线程连接开游标；
        # 裸抛：同 SyncConnection.__getattr__（保住异常载体普查钉的 Call 形判据）
        if name.startswith("_"):
            raise AttributeError
        cur = self._cur if self._cur is not None else self._open()
        return getattr(cur, name)

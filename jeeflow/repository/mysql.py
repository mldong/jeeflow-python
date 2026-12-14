"""MySQL 适配器（aiomysql）——连接池 + `%s` 占位符。

> 连接池必须 `autocommit=True` 创建：无事务时每条语句立即提交，
> `with_tx` 内 begin/commit/rollback 显式控制（与 Go database/sql 语义对齐）。
> 惰性引用：不安装 aiomysql 也能导入本包（类型标注仅 TYPE_CHECKING 时可见）。
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional, Sequence

from .base import SqlAdapter, SqlConnection
from .sync import is_disconnect_error

if TYPE_CHECKING:
    import aiomysql


class MysqlConnection(SqlConnection):
    """包装 aiomysql.Connection——每次操作临时 cursor"""

    def __init__(self, conn: aiomysql.Connection):
        self._conn = conn

    async def execute(self, sql: str, args: Sequence[Any]) -> None:
        async with self._conn.cursor() as cur:
            await cur.execute(sql, args)

    async def fetchone(self, sql: str, args: Sequence[Any]) -> Optional[tuple]:
        async with self._conn.cursor() as cur:
            await cur.execute(sql, args)
            return await cur.fetchone()

    async def fetchall(self, sql: str, args: Sequence[Any]) -> list[tuple]:
        async with self._conn.cursor() as cur:
            await cur.execute(sql, args)
            return await cur.fetchall()

    async def begin(self) -> None:
        await self._conn.begin()

    async def commit(self) -> None:
        await self._conn.commit()

    async def rollback(self) -> None:
        await self._conn.rollback()


class MySqlAdapter(SqlAdapter):
    """aiomysql 连接池适配器"""

    placeholder = "%s"

    def __init__(self, pool: aiomysql.Pool):
        self._pool = pool

    async def acquire(self) -> MysqlConnection:
        # 借出即探活：aiomysql 的 _fill_free_pool 能清 at_eof/eof_received/recycle 过期件，
        # 但 RST/黑洞类断连在借出瞬间仍可能吃一次 2013 —— ping(reconnect=True) 自愈，
        # 失败按断连码重取一条再探一次（非断连异常原样抛出）。
        conn = await self._pool.acquire()
        try:
            await conn.ping(reconnect=True)
        except Exception as exc:
            conn.close()
            await self._pool.release(conn)
            if not is_disconnect_error(exc):
                raise
            conn = await self._pool.acquire()
            try:
                await conn.ping(reconnect=True)
            except Exception:
                conn.close()
                await self._pool.release(conn)
                raise
        return MysqlConnection(conn)

    async def release(self, conn: SqlConnection) -> None:
        # aiomysql 0.3.2 pool.py:221 —— conn.closed 时只回收 _used 槽、不入 free list，
        # 故无需在此分支：已关闭连接交给池回收即可。
        await self._pool.release(conn._conn)

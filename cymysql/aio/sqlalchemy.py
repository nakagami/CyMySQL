from typing import Any

from sqlalchemy.connectors.asyncio import (
    AsyncAdapt_dbapi_connection,
    AsyncAdapt_dbapi_cursor,
    AsyncAdapt_dbapi_module,
    AsyncAdapt_terminate,
)
from sqlalchemy.dialects.mysql.cymysql import MySQLDialect_cymysql
from sqlalchemy import pool, util
try:
    from sqlalchemy.util.concurrency import await_
except ImportError:
    from sqlalchemy.util.concurrency import await_only as await_

try:
    from sqlalchemy.util.concurrency import await_fallback
except ImportError:
    await_fallback = None

import cymysql
from cymysql import aio


class AsyncAdapt_cymysql_cursor(AsyncAdapt_dbapi_cursor):
    def setinputsizes(self, *inputsizes: Any) -> None:
        self._cursor.setinputsizes(*inputsizes)


class AsyncAdapt_cymysql_connection(
    AsyncAdapt_terminate, AsyncAdapt_dbapi_connection
):
    _cursor_cls = AsyncAdapt_cymysql_cursor
    await_ = staticmethod(await_)

    @property
    def charset(self) -> str:
        return self._connection.charset

    def ping(self, reconnect: bool = False) -> None:
        self.await_(self._connection.ping(reconnect))

    def character_set_name(self) -> str:
        return self._connection.character_set_name()

    def autocommit(self, value: Any) -> None:
        self.await_(self._connection.autocommit(value))

    def get_autocommit(self) -> bool:
        return self._connection.get_autocommit()

    async def _terminate_graceful_close(self) -> None:
        await self._connection.close()

    def _terminate_force_close(self) -> None:
        socket = getattr(self._connection, "socket", None)
        if socket is not None:
            socket.close()


class AsyncAdaptFallback_cymysql_connection(AsyncAdapt_cymysql_connection):
    if await_fallback is not None:
        await_ = staticmethod(await_fallback)


class AsyncAdapt_cymysql_dbapi(AsyncAdapt_dbapi_module):
    __name__ = "cymysql"

    def __init__(self) -> None:
        if "__init__" in AsyncAdapt_dbapi_module.__dict__:
            super().__init__(aio, dbapi_module=cymysql)
        self.paramstyle = cymysql.paramstyle

        for name in (
            "Warning",
            "Error",
            "InterfaceError",
            "DataError",
            "DatabaseError",
            "OperationalError",
            "IntegrityError",
            "ProgrammingError",
            "InternalError",
            "NotSupportedError",
            "NUMBER",
            "STRING",
            "DATETIME",
            "BINARY",
            "TIMESTAMP",
            "Binary",
        ):
            setattr(self, name, getattr(cymysql, name))

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        creator = kwargs.pop("async_creator_fn", aio.connect)
        async_fallback = util.asbool(kwargs.pop("async_fallback", False))
        connection_awaitable = creator(*args, **kwargs)
        if async_fallback and await_fallback is not None:
            return AsyncAdaptFallback_cymysql_connection(
                self, await_fallback(connection_awaitable)
            )

        create = getattr(AsyncAdapt_cymysql_connection, "create", None)
        if create is not None:
            return await_(create(self, connection_awaitable))
        return AsyncAdapt_cymysql_connection(
            self, await_(connection_awaitable)
        )


class MySQLDialect_cymysql_async(MySQLDialect_cymysql):
    driver = "cymysql_async"
    is_async = True
    has_terminate = True
    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls) -> AsyncAdapt_cymysql_dbapi:
        return AsyncAdapt_cymysql_dbapi()

    @classmethod
    def get_pool_class(cls, url: Any) -> type:
        if (
            await_fallback is not None
            and util.asbool(url.query.get("async_fallback", False))
        ):
            fallback_pool = getattr(
                pool, "FallbackAsyncAdaptedQueuePool", None
            )
            if fallback_pool is not None:
                return fallback_pool
        return pool.AsyncAdaptedQueuePool

    def do_terminate(self, dbapi_connection: Any) -> None:
        dbapi_connection.terminate()

    def get_driver_connection(self, connection: Any) -> Any:
        return connection._connection

    def _found_rows_client_flag(self) -> int:
        return cymysql.constants.CLIENT.FOUND_ROWS


dialect = MySQLDialect_cymysql_async

import asyncio
import os
import unittest

import pytest

sqlalchemy = pytest.importorskip("sqlalchemy")
from sqlalchemy import text  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402


class SQLAlchemyAsyncTestCase(unittest.TestCase):
    def test_async_engine(self):
        async def test():
            password = os.environ.get("MYSQL_ROOT_PASSWORD", "")
            engine = create_async_engine(
                "mysql+cymysql_async://"
                f"root:{password}@127.0.0.1:3306/test_cymysql"
                "?charset=utf8mb4",
                connect_args={
                    "init_command": "SET @cymysql_async_initialized = 42",
                    "sql_mode": "ANSI",
                },
                pool_pre_ping=True,
            )

            try:
                self.assertTrue(engine.dialect.is_async)
                async with engine.begin() as connection:
                    result = await connection.execute(
                        text("SELECT :answer AS answer"), {"answer": 42}
                    )
                    self.assertEqual(result.scalar_one(), 42)
                    result = await connection.execute(
                        text("SELECT @cymysql_async_initialized")
                    )
                    self.assertEqual(result.scalar_one(), 42)

                    await connection.execute(
                        text(
                            "CREATE TEMPORARY TABLE cymysql_async_value "
                            "(value INTEGER)"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO cymysql_async_value VALUES (:value)"
                        ),
                        {"value": 42},
                    )
                    result = await connection.execute(
                        text("SELECT value FROM cymysql_async_value")
                    )
                    self.assertEqual(result.scalar_one(), 42)

                ticks = 0

                async def count_ticks():
                    nonlocal ticks
                    while ticks < 5:
                        await asyncio.sleep(0.01)
                        ticks += 1

                ticker = asyncio.create_task(count_ticks())
                async with engine.connect() as connection:
                    await connection.execute(text("SELECT SLEEP(0.05)"))
                self.assertGreater(ticks, 0)
                await ticker
                self.assertEqual(ticks, 5)
            finally:
                await engine.dispose()

            fallback_engine = create_async_engine(
                "mysql+cymysql_async://"
                f"root:{password}@127.0.0.1:3306/test_cymysql"
                "?charset=utf8mb4&async_fallback=true"
            )
            try:
                async with fallback_engine.connect() as connection:
                    result = await connection.execute(text("SELECT 42"))
                    self.assertEqual(result.scalar_one(), 42)
            finally:
                await fallback_engine.dispose()

        asyncio.run(test())

        from cymysql.aio import sqlalchemy as sqlalchemy_adapter

        if sqlalchemy_adapter.await_fallback is None:
            return

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            fallback_connection = (
                sqlalchemy_adapter.AsyncAdapt_cymysql_dbapi().connect(
                    host="127.0.0.1",
                    user="root",
                    passwd=os.environ.get("MYSQL_ROOT_PASSWORD", ""),
                    db="test_cymysql",
                    async_fallback=True,
                )
            )
            try:
                fallback_connection.ping()
                fallback_connection.autocommit(True)
                fallback_connection.autocommit(False)
            finally:
                fallback_connection.close()
        finally:
            loop.close()
            asyncio.set_event_loop(None)


if __name__ == "__main__":
    unittest.main()

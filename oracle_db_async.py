"""
Asyncio version of the Oracle Autonomous Database Library.

Same configuration, errors and method names as ``oracle_db_lib.OracleDBLib``;
use it in FastAPI and other asyncio applications, where the synchronous class
would block the event loop.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

import oracledb

import oracle_db_lib as _lib
from oracle_db_lib import (
    OracleDBConfig,
    OracleDBConnectionError,
    OracleDBError,
    Params,
    Row,
)

__all__ = ["AsyncOracleDBLib", "AsyncOracleDBTransaction"]

logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())


class _AsyncOperations:
    """Query and CRUD methods; see ``oracle_db_lib`` for the full descriptions."""

    config: OracleDBConfig

    def _session(self):
        """Return an async context manager that yields the connection to use."""
        raise NotImplementedError

    async def _after_write(self, connection: oracledb.AsyncConnection) -> None:
        raise NotImplementedError

    @asynccontextmanager
    async def _cursor(
        self, context: str
    ) -> AsyncIterator[tuple[oracledb.AsyncConnection, oracledb.AsyncCursor]]:
        async with self._session() as connection:
            try:
                with connection.cursor() as cursor:
                    if connection.outputtypehandler is None:
                        cursor.outputtypehandler = self.config.output_type_handler
                    yield connection, cursor
            except oracledb.Error as e:
                raise _lib._wrap_error(e, context) from e

    # Queries

    async def execute_query(self, query: str, params: Params = None) -> list[Row]:
        """Execute a SELECT query and return results as list of dictionaries"""
        async with self._cursor("Query execution failed") as (_, cursor):
            await cursor.execute(query, params, **self.config.fetch_arguments())
            _lib._return_dicts(cursor)
            return await cursor.fetchall()

    async def execute_single_query(self, query: str, params: Params = None) -> Row | None:
        """Execute a SELECT query and return the first row, or None"""
        async with self._cursor("Query execution failed") as (_, cursor):
            await cursor.execute(query, params, **self.config.fetch_arguments())
            _lib._return_dicts(cursor)
            return await cursor.fetchone()

    async def stream(
        self, query: str, params: Params = None, batch_size: int = 1000
    ) -> AsyncIterator[Row]:
        """
        Yield the rows of a SELECT query one at a time (``async for``)

        If the loop can stop early, wrap the iterator in
        ``contextlib.aclosing()`` so that the connection is released at once.
        """
        async with self._cursor("Query execution failed") as (_, cursor):
            cursor.arraysize = batch_size
            cursor.prefetchrows = batch_size
            await cursor.execute(query, params, **self.config.fetch_arguments())
            _lib._return_dicts(cursor)
            async for row in cursor:
                yield row

    async def fetch_dataframe(
        self, query: str, params: Params = None, output: str = "pandas"
    ) -> Any:
        """Execute a SELECT query and return a pandas, pyarrow or oracledb data frame"""
        _lib._check_dataframe_output(output)
        async with self._cursor("Query execution failed") as (connection, _):
            frame = await connection.fetch_df_all(
                _lib._own_statement(query, "data frame"),
                params,
                fetch_decimals=self.config.fetch_decimals,
            )
        return _lib._convert_dataframe(frame, output)

    # Statements

    async def execute_non_query(self, query: str, params: Params = None) -> int:
        """Execute INSERT, UPDATE, DELETE queries and return the affected rows"""
        async with self._cursor("Query execution failed") as (connection, cursor):
            await cursor.execute(query, params)
            affected = cursor.rowcount
            await self._after_write(connection)
            return affected

    async def execute_batch(
        self, query: str, params_list: Sequence[Any], batch_size: int | None = None
    ) -> int:
        """Execute a statement once per set of parameters, in one transaction"""
        if not params_list:
            return 0
        async with self._cursor("Batch execution failed") as (connection, cursor):
            affected = 0
            for batch in _lib._batches(params_list, batch_size):
                await cursor.executemany(query, batch)
                affected += cursor.rowcount
            await self._after_write(connection)
            return affected

    async def call_procedure(
        self, name: str, params: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> list[Any]:
        """Call a PL/SQL procedure and return its positional parameters"""
        positional, named = _lib._split_call_params(params)
        async with self._cursor("Procedure call failed") as (connection, cursor):
            result = await cursor.callproc(_lib._table(name), positional, named)
            await self._after_write(connection)
            return result

    async def call_function(
        self,
        name: str,
        return_type: Any,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Call a PL/SQL function and return its result"""
        positional, named = _lib._split_call_params(params)
        async with self._cursor("Function call failed") as (connection, cursor):
            result = await cursor.callfunc(_lib._table(name), return_type, positional, named)
            await self._after_write(connection)
            return result

    # CRUD Operations

    async def create(self, table: str, data: Mapping[str, Any]) -> int:
        """Insert a new record"""
        return await self.execute_non_query(*_lib._insert_sql(table, data))

    async def create_returning(
        self, table: str, data: Mapping[str, Any], returning: str, return_type: Any = int
    ) -> Any:
        """Insert a new record and return a column generated by the database"""
        sql, binds = _lib._insert_sql(table, data)
        sql += f" RETURNING {_lib._column(returning)} INTO :returned"
        async with self._cursor("Query execution failed") as (connection, cursor):
            returned = cursor.var(return_type)
            await cursor.execute(sql, {**binds, "returned": returned})
            value = returned.getvalue()[0]
            await self._after_write(connection)
            return value

    async def create_many(
        self, table: str, rows: Sequence[Mapping[str, Any]], batch_size: int | None = None
    ) -> int:
        """Insert many records, with the same keys, in one transaction"""
        if not rows:
            return 0
        sql, values = _lib._insert_many_sql(table, rows)
        return await self.execute_batch(sql, values, batch_size)

    async def upsert(self, table: str, data: Mapping[str, Any], key_columns: Sequence[str]) -> int:
        """Update the record with these keys, or insert it if there is none"""
        sql, binds = _lib._merge_sql(table, data, key_columns)
        async with self._cursor("Query execution failed") as (connection, cursor):
            for name, lob_type in _lib._large_binds(binds).items():
                binds[name] = await connection.createlob(lob_type, binds[name])
            await cursor.execute(sql, binds)
            affected = cursor.rowcount
            await self._after_write(connection)
            return affected

    async def read(
        self,
        table: str,
        where_clause: str = "",
        params: Params = None,
        fetch_size: int | None = None,
        *,
        columns: Sequence[str] | None = None,
        order_by: str | None = None,
        offset: int | None = None,
    ) -> list[Row]:
        """Read records from table"""
        sql = _lib._select_sql(table, where_clause, fetch_size, columns, order_by, offset)
        return await self.execute_query(sql, params)

    async def read_one(
        self,
        table: str,
        where_clause: str = "",
        params: Params = None,
        *,
        columns: Sequence[str] | None = None,
        order_by: str | None = None,
    ) -> Row | None:
        """Read single record from table, or None"""
        sql = _lib._select_sql(table, where_clause, 1, columns, order_by)
        return await self.execute_single_query(sql, params)

    async def update(
        self,
        table: str,
        data: Mapping[str, Any],
        where_clause: str,
        where_params: Mapping[str, Any] | None = None,
    ) -> int:
        """Update records"""
        sql, binds = _lib._update_sql(table, data, where_clause, where_params)
        return await self.execute_non_query(sql, binds)

    async def delete(self, table: str, where_clause: str, params: Params = None) -> int:
        """Delete records"""
        return await self.execute_non_query(_lib._delete_sql(table, where_clause), params)

    # Schema introspection

    async def table_exists(self, table_name: str) -> bool:
        """Check if a table exists in the current user's schema"""
        result = await self.execute_single_query(
            _lib._TABLE_EXISTS_SQL, {"table_name": table_name}
        )
        return bool(result and result["COUNT"] > 0)

    async def get_table_columns(self, table_name: str) -> list[Row]:
        """Get name, type, nullability and default of each column of a table"""
        return await self.execute_query(_lib._TABLE_COLUMNS_SQL, {"table_name": table_name})


class AsyncOracleDBTransaction(_AsyncOperations):
    """Operations that are committed or rolled back together."""

    def __init__(self, config: OracleDBConfig, connection: oracledb.AsyncConnection):
        self.config = config
        self._connection: oracledb.AsyncConnection | None = connection

    @asynccontextmanager
    async def _session(self) -> AsyncIterator[oracledb.AsyncConnection]:
        yield self.connection

    async def _after_write(self, connection: oracledb.AsyncConnection) -> None:
        pass  # committed when the transaction ends

    @property
    def connection(self) -> oracledb.AsyncConnection:
        """The underlying connection, for features this class does not cover."""
        if self._connection is None:
            raise OracleDBError("The transaction has already ended")
        return self._connection


class AsyncOracleDBLib(_AsyncOperations):
    """
    Oracle Autonomous Database Library for asyncio.

    Unlike the synchronous class, the constructor does not connect: use
    ``async with``, or call ``open()`` and ``close()``.

    Example:
        >>> async with AsyncOracleDBLib() as db:
        ...     users = await db.read('users', 'age > :min_age', {'min_age': 25})
    """

    def __init__(
        self,
        config: OracleDBConfig | None = None,
        *,
        env_file: str | os.PathLike | None = None,
        **overrides: Any,
    ):
        self.pool: oracledb.AsyncConnectionPool | None = None
        self.active_connection_method: str | None = None
        self.config = _lib._resolve_config(config, env_file, overrides)
        self.connection_method = self.config.connection_method

    async def open(self) -> AsyncOracleDBLib:
        """Create the pool, trying each configured method until one works"""
        if self.pool is not None:
            return self
        methods = self.config.methods()
        for method in methods:
            pool = None
            try:
                logger.info("Connecting to Oracle Database using %s...", method)
                pool = _lib._new_pool(oracledb.create_pool_async, self.config, method)
                async with pool.acquire() as connection:
                    await connection.ping()
            except oracledb.Error as e:
                if pool is not None:
                    await _close_quietly(pool, force=True)
                if method == methods[-1] or _lib._is_auth_error(e):
                    raise _lib._wrap_error(
                        e, f"Failed to create connection pool ({method})", OracleDBConnectionError
                    ) from e
                logger.warning("%s connection failed, trying the next method: %s", method, e)
            else:
                self.pool = pool
                self.active_connection_method = method
                logger.info("Connection pool created using %s", method)
                break
        return self

    @asynccontextmanager
    async def get_connection(self) -> AsyncIterator[oracledb.AsyncConnection]:
        """Yield a pooled connection; nothing is committed automatically"""
        if self.pool is None:
            raise OracleDBConnectionError("The connection pool is not open")
        try:
            connection = await self.pool.acquire()
        except oracledb.Error as e:
            raise _lib._wrap_error(e, "Database connection error", OracleDBConnectionError) from e
        settings: dict[str, Any] = {}
        try:
            settings = _lib._save_settings(connection)
            if self.config.call_timeout > 0:
                connection.call_timeout = self.config.call_timeout
            yield connection
        except BaseException as e:
            try:
                await connection.rollback()
            except oracledb.Error as rollback_error:
                logger.warning("Rollback failed: %s", rollback_error)
            if isinstance(e, oracledb.Error):
                raise _lib._wrap_error(e, "Database connection error") from e
            raise
        finally:
            _lib._restore_settings(connection, settings)
            await _close_quietly(connection)

    def _session(self):
        return self.get_connection()

    async def _after_write(self, connection: oracledb.AsyncConnection) -> None:
        await connection.commit()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncOracleDBTransaction]:
        """Run several operations as one: commit at the end, roll back on error"""
        async with self.get_connection() as connection:
            connection.autocommit = False  # a session_callback may have set it
            tx = AsyncOracleDBTransaction(self.config, connection)
            try:
                yield tx
                await connection.commit()
            finally:
                tx._connection = None

    async def execute_queries(
        self, queries: Sequence[str | tuple[str, Params]]
    ) -> list[list[Row]]:
        """
        Execute several independent SELECT queries with one pipeline

        With Oracle Database 23ai or later they share a single round trip; with
        older versions they run one after the other.

        Args:
            queries: SQL strings, or (SQL, parameters) tuples

        Returns:
            One list of dictionaries per query, in the same order
        """
        pipeline = oracledb.create_pipeline()
        for query in queries:
            sql, params = (query, None) if isinstance(query, str) else query
            pipeline.add_fetchall(
                _lib._own_statement(sql, "pipeline"), params, **self.config.fetch_arguments()
            )
        if not pipeline.operations:
            return []
        async with self._cursor("Pipeline execution failed") as (connection, _):
            results = await connection.run_pipeline(pipeline)
        return [
            [dict(zip([column.name for column in result.columns], row)) for row in result.rows]
            for result in results
        ]

    def get_connection_info(self) -> dict[str, str]:
        """Get information about the current connection"""
        return _lib._connection_info(self.config, self.active_connection_method, self.pool)

    def get_pool_stats(self) -> dict[str, int]:
        """Get the number of opened, busy and idle connections, and the limits"""
        return _lib._pool_stats(self.pool)

    async def health_check(self) -> dict[str, Any]:
        """Check the database with a round trip; never raises for a database error"""
        start = time.perf_counter()
        error = None
        try:
            async with self.get_connection() as connection:
                await connection.ping()
        except OracleDBError as e:
            error = str(e)
        return {
            "healthy": error is None,
            "latency_ms": round((time.perf_counter() - start) * 1000, 2),
            "error": error,
            "pool": self.get_pool_stats(),
        }

    async def close(self, force: bool = False) -> None:
        """Close the connection pool"""
        if self.pool is None:
            return
        try:
            await self.pool.close(force=force)
        except oracledb.Error as e:
            raise _lib._wrap_error(e, "Failed to close the pool", OracleDBConnectionError) from e
        self.pool = None
        self.active_connection_method = None
        logger.info("Connection pool closed")

    async def __aenter__(self) -> AsyncOracleDBLib:
        return await self.open()

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close(force=exc_type is not None)


async def _close_quietly(resource: Any, **options: Any) -> None:
    try:
        await resource.close(**options)
    except oracledb.Error as e:
        logger.warning("Close failed: %s", e)

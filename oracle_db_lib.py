"""
Oracle Autonomous Database Library (v2).

High-level, synchronous helpers on top of python-oracledb. The asyncio version
lives in ``oracle_db_async.py`` and shares configuration, errors and SQL
generation with this module.

Requires Python 3.10+, oracledb 26.2+ and python-dotenv 1.2.4+.
"""

from __future__ import annotations

# Standard library imports
import decimal
import logging
import os
import re
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, fields, replace
from typing import Any

# Third-party imports
import oracledb
from dotenv import dotenv_values, find_dotenv

__version__ = "2.1.0"

__all__ = [
    "OracleDBConfig",
    "OracleDBConfigError",
    "OracleDBConnectionError",
    "OracleDBError",
    "OracleDBIntegrityError",
    "OracleDBLib",
    "OracleDBQueryError",
    "OracleDBTimeoutError",
    "OracleDBTransaction",
]

# A library must not configure the root logger: that belongs to the application
logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())

Row = dict[str, Any]
Params = Mapping[str, Any] | Sequence[Any] | None


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class OracleDBError(Exception):
    """
    Base exception for every failure raised by this library.

    Attributes:
        code: Full error code such as "ORA-00001" or "DPY-6005", if known
        is_recoverable: True when the driver says the operation may succeed if
            retried on a new connection
        offset: Position of the error in the SQL text, if known
    """

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        is_recoverable: bool = False,
        offset: int | None = None,
    ):
        super().__init__(message)
        self.code = code
        self.is_recoverable = is_recoverable
        self.offset = offset


class OracleDBConfigError(OracleDBError):
    """Missing or invalid configuration."""


class OracleDBConnectionError(OracleDBError):
    """The database cannot be reached, or the connection was lost."""


class OracleDBTimeoutError(OracleDBConnectionError):
    """A call exceeded its timeout, or no pooled connection became free in time."""


class OracleDBQueryError(OracleDBError):
    """A SQL or PL/SQL statement failed."""


class OracleDBIntegrityError(OracleDBQueryError):
    """A constraint was violated (unique key, foreign key, NOT NULL, ...)."""


_TIMEOUT_CODES = {"DPY-4005", "DPY-4024"}
# Wrong credentials, or locked account: retrying only brings the lockout closer
_AUTH_ERROR_CODES = {1017, 28000}


def _wrap_error(
    exc: oracledb.Error,
    context: str,
    default: type[OracleDBError] = OracleDBQueryError,
) -> OracleDBError:
    """Translate a driver exception into the matching library exception."""
    info = exc.args[0] if exc.args else None
    code = getattr(info, "full_code", None) or None
    if code in _TIMEOUT_CODES:
        cls: type[OracleDBError] = OracleDBTimeoutError
    elif isinstance(exc, oracledb.IntegrityError):
        cls = OracleDBIntegrityError
    elif getattr(info, "is_session_dead", False):
        cls = OracleDBConnectionError
    else:
        cls = default
    return cls(
        f"{context}: {exc}",
        code=code,
        is_recoverable=bool(getattr(info, "isrecoverable", False)),
        offset=getattr(info, "offset", None) or None,
    )


def _is_auth_error(exc: oracledb.Error) -> bool:
    info = exc.args[0] if exc.args else None
    return getattr(info, "code", None) in _AUTH_ERROR_CODES


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _to_bool(value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"not a boolean: {value!r}")


# field name -> (environment variable, converter)
_ENV_FIELDS: dict[str, tuple[str, Any]] = {
    "user": ("DB_USER", str),
    "password": ("DB_PASSWORD", str),
    "host": ("DB_HOST", str),
    "port": ("DB_PORT", int),
    "service": ("DB_SERVICE", str),
    "protocol": ("DB_PROTOCOL", str),
    "dsn": ("DB_DSN", str),
    "wallet_dir": ("DB_WALLET_DIR", str),
    "wallet_password": ("DB_WALLET_PASSWORD", str),
    "connection_method": ("DB_CONNECTION_METHOD", str),
    "min_pool_size": ("DB_MIN_POOL_SIZE", int),
    "max_pool_size": ("DB_MAX_POOL_SIZE", int),
    "pool_increment": ("DB_POOL_INCREMENT", int),
    "pool_timeout": ("DB_POOL_TIMEOUT", int),
    "pool_wait_timeout": ("DB_POOL_WAIT_TIMEOUT", int),
    "pool_max_lifetime": ("DB_POOL_MAX_LIFETIME", int),
    "pool_ping_interval": ("DB_POOL_PING_INTERVAL", int),
    "connect_timeout": ("DB_CONNECT_TIMEOUT", float),
    "retry_count": ("DB_RETRY_COUNT", int),
    "retry_delay": ("DB_RETRY_DELAY", int),
    "call_timeout": ("DB_CALL_TIMEOUT", int),
    "statement_cache_size": ("DB_STATEMENT_CACHE_SIZE", int),
    "fetch_decimals": ("DB_FETCH_DECIMALS", _to_bool),
}

# With one of these in pool_options, DB_USER/DB_PASSWORD are not needed
_TOKEN_OPTIONS = {"access_token", "token_auth", "extra_auth_params"}


# create_pool() arguments that a connect descriptor can also define
_DESCRIPTOR_OPTIONS = {"tcp_connect_timeout", "retry_count", "retry_delay"}

_LOB_FETCH_TYPES = {
    oracledb.DB_TYPE_CLOB: oracledb.DB_TYPE_LONG,
    oracledb.DB_TYPE_NCLOB: oracledb.DB_TYPE_LONG_NVARCHAR,
    oracledb.DB_TYPE_BLOB: oracledb.DB_TYPE_LONG_RAW,
}


def _check_wallet_password(wallet_dir: str, password: str | None) -> None:
    """The password is only needed if the key in the wallet is encrypted."""
    if password:
        return
    try:
        with open(os.path.join(wallet_dir, "ewallet.pem"), encoding="latin-1") as file:
            encrypted = "ENCRYPTED" in file.read()
    except OSError:
        return  # the driver reports a missing or unreadable wallet
    if encrypted:
        raise OracleDBConfigError(
            "mTLS connection requires DB_WALLET_PASSWORD: the key in the wallet is encrypted"
        )


def _default_env() -> dict[str, str]:
    """
    Values of the default .env files, read without changing ``os.environ``.

    The file next to this module (or in a parent folder) wins over the one in
    the working directory, which is what matters when the library is installed
    with pip.
    """
    values: dict[str, str] = {}
    for path in (find_dotenv(usecwd=True), find_dotenv()):
        if path:
            values.update({k: v for k, v in dotenv_values(path).items() if v is not None})
    return values


@dataclass(frozen=True, kw_only=True)
class OracleDBConfig:
    """
    Connection and pool settings. Secrets are never shown by ``repr()``.

    Every field except ``pool_options`` can come from an environment variable:
    see ``from_env()``.
    """

    user: str | None = None
    password: str | None = field(default=None, repr=False)

    # TLS (no wallet)
    host: str | None = None
    port: int = 1522
    service: str | None = None
    protocol: str = "tcps"  # "tcp" is unencrypted: local databases only

    # mTLS (wallet)
    dsn: str | None = None
    wallet_dir: str | None = None
    wallet_password: str | None = field(default=None, repr=False)

    connection_method: str = "auto"  # auto, tls, mtls

    # Pool
    min_pool_size: int = 1
    max_pool_size: int = 5
    pool_increment: int = 1
    pool_timeout: int = 30  # seconds an idle connection is kept
    pool_wait_timeout: int = 0  # ms to wait for a free connection, 0 = forever
    pool_max_lifetime: int = 0  # seconds, 0 = unlimited
    pool_ping_interval: int = 60  # seconds idle before a connection is pinged

    # Network and statements. None = the value in the wallet's tnsnames.ora, or
    # the driver default (20 seconds, no retries, 1 second)
    connect_timeout: float | None = None  # seconds
    retry_count: int | None = None
    retry_delay: int | None = None  # seconds
    call_timeout: int = 0  # ms per database round trip, 0 = unlimited
    statement_cache_size: int | None = None  # None = driver default
    fetch_decimals: bool | None = None  # True = NUMBER as decimal.Decimal

    # Extra arguments passed as they are to oracledb.create_pool()
    pool_options: Mapping[str, Any] = field(default_factory=dict, repr=False)

    def __post_init__(self):
        object.__setattr__(self, "connection_method", self.connection_method.lower())
        object.__setattr__(self, "protocol", self.protocol.lower())
        if self.wallet_dir:
            object.__setattr__(self, "wallet_dir", os.path.expanduser(self.wallet_dir))
        self._validate()

    @classmethod
    def from_env(cls, env_file: str | os.PathLike | None = None, **overrides: Any) -> OracleDBConfig:
        """
        Build the configuration from environment variables and .env files.

        Files are read without changing ``os.environ``, so several databases
        can be used in one process. Environment variables win over the default
        .env file.

        Args:
            env_file: Optional .env file, read instead of the default one. Its
                values win over the environment
            **overrides: Field values that win over everything else
        """
        env: dict[str, str | None]
        if env_file is None:
            env = {**_default_env(), **os.environ}
        else:
            # The default file may describe another database: a value missing
            # here must not come from there
            path = os.path.expanduser(env_file)
            if not os.path.isfile(path):
                raise OracleDBConfigError(f"Environment file not found: {env_file}")
            env = {**os.environ, **dotenv_values(path)}

        values: dict[str, Any] = {}
        for name, (variable, convert) in _ENV_FIELDS.items():
            raw = env.get(variable)
            if raw is None or raw == "":
                continue
            try:
                values[name] = convert(raw)
            except ValueError as e:
                raise OracleDBConfigError(f"Invalid value for {variable}") from e

        return cls(**{**values, **cls._check_names(overrides)})

    @classmethod
    def _check_names(cls, overrides: dict[str, Any]) -> dict[str, Any]:
        unknown = set(overrides) - {f.name for f in fields(cls)}
        if unknown:
            raise OracleDBConfigError(f"Unknown settings: {', '.join(sorted(unknown))}")
        return overrides

    def _validate(self):
        if not self.uses_token and not (self.user and self.password):
            raise OracleDBConfigError("Missing required environment variables: DB_USER, DB_PASSWORD")
        if self.connection_method not in {"auto", "tls", "mtls"}:
            raise OracleDBConfigError(f"Invalid connection method: {self.connection_method}")
        if self.protocol not in {"tcps", "tcp"}:
            raise OracleDBConfigError(f"Invalid protocol: {self.protocol} (use tcps or tcp)")
        if self.connection_method == "tls" and not self.has_tls:
            raise OracleDBConfigError("TLS connection requires DB_HOST and DB_SERVICE")
        if self.connection_method == "mtls":
            if not (self.dsn and self.wallet_dir):
                raise OracleDBConfigError("mTLS connection requires DB_DSN and DB_WALLET_DIR")
            if not os.path.isdir(self.wallet_dir):
                raise OracleDBConfigError(f"Wallet directory not found: {self.wallet_dir}")
            if "wallet_password" not in self.pool_options:
                _check_wallet_password(self.wallet_dir, self.wallet_password)
        if not 0 <= self.min_pool_size <= self.max_pool_size or self.max_pool_size < 1:
            raise OracleDBConfigError("Pool sizes must satisfy 0 <= min <= max and max >= 1")

    @property
    def uses_token(self) -> bool:
        return bool(_TOKEN_OPTIONS & set(self.pool_options))

    @property
    def has_tls(self) -> bool:
        return bool(self.host and self.service)

    @property
    def has_mtls(self) -> bool:
        return bool(self.dsn and self.wallet_dir and os.path.isdir(self.wallet_dir))

    def methods(self) -> list[str]:
        """Connection methods to try, in order."""
        if self.connection_method != "auto":
            return [self.connection_method]
        available = [m for m, usable in (("tls", self.has_tls), ("mtls", self.has_mtls)) if usable]
        if not available:
            raise OracleDBConfigError(
                "Auto-detection failed: set DB_HOST and DB_SERVICE for TLS, or "
                "DB_DSN and an existing DB_WALLET_DIR for mTLS"
            )
        return available

    def pool_arguments(self, method: str) -> dict[str, Any]:
        """Arguments for ``oracledb.create_pool()`` / ``create_pool_async()``."""
        arguments: dict[str, Any] = {
            "min": self.min_pool_size,
            "max": self.max_pool_size,
            "increment": self.pool_increment,
            "timeout": self.pool_timeout,
            "max_lifetime_session": self.pool_max_lifetime,
            "ping_interval": self.pool_ping_interval,
        }
        for name, value in (
            ("tcp_connect_timeout", self.connect_timeout),
            ("retry_count", self.retry_count),
            ("retry_delay", self.retry_delay),
        ):
            if value is not None:
                arguments[name] = value
        # A token replaces the credentials: DB_USER and DB_PASSWORD, which may
        # still be in the environment, belong to a different login
        if not self.uses_token:
            arguments.update(user=self.user, password=self.password)
        if self.pool_wait_timeout > 0:
            arguments["getmode"] = oracledb.POOL_GETMODE_TIMEDWAIT
            arguments["wait_timeout"] = self.pool_wait_timeout
        if self.statement_cache_size is not None:
            arguments["stmtcachesize"] = self.statement_cache_size

        if method == "tls":
            arguments.update(
                host=self.host,
                port=self.port,
                service_name=self.service,
                protocol=self.protocol,
            )
        else:
            arguments.update(
                dsn=self.dsn,
                config_dir=self.wallet_dir,
                wallet_location=self.wallet_dir,
                wallet_password=self.wallet_password,
            )
        arguments.update(self.pool_options)

        if method == "mtls":
            _check_wallet_password(arguments["wallet_location"], arguments["wallet_password"])
            if _DESCRIPTOR_OPTIONS & set(arguments) and "params" not in arguments:
                # With dsn, the driver lets tnsnames.ora win over the arguments.
                # With params, the arguments win
                params = oracledb.PoolParams(config_dir=arguments["config_dir"])
                params.parse_connect_string(arguments.pop("dsn"))
                arguments["params"] = params
        return arguments

    def fetch_arguments(self) -> dict[str, Any]:
        """Arguments for ``Cursor.execute()`` when it runs a query."""
        # LOBs are fetched as str/bytes: a LOB locator would be useless once
        # the connection has gone back to the pool
        arguments: dict[str, Any] = {"fetch_lobs": False}
        if self.fetch_decimals is not None:
            arguments["fetch_decimals"] = self.fetch_decimals
        return arguments

    def output_type_handler(self, cursor: Any, metadata: Any) -> Any:
        """
        Fetch LOBs as str/bytes, and numbers as ``fetch_decimals`` says.

        The library sets it on its own cursors, because the driver ignores
        ``fetch_arguments()`` when the same SQL has already run on the
        connection with other options. Set it as ``outputtypehandler`` to get
        the same types from a cursor of yours.
        """
        fetch_type = _LOB_FETCH_TYPES.get(metadata.type_code)
        if metadata.type_code is oracledb.DB_TYPE_NUMBER and self.fetch_decimals is not None:
            fetch_type = decimal.Decimal if self.fetch_decimals else oracledb.DB_TYPE_NUMBER
        if fetch_type is None:
            return None
        return cursor.var(fetch_type, arraysize=cursor.arraysize)


def _resolve_config(
    config: OracleDBConfig | None,
    env_file: str | os.PathLike | None,
    overrides: dict[str, Any],
) -> OracleDBConfig:
    if config is None:
        return OracleDBConfig.from_env(env_file, **overrides)
    if env_file is not None:
        raise OracleDBConfigError("Pass either config or env_file, not both")
    return replace(config, **OracleDBConfig._check_names(overrides))


# ---------------------------------------------------------------------------
# SQL generation (shared by the sync and async classes)
# ---------------------------------------------------------------------------


def _table(name: str) -> str:
    """Check a table, view or program name: names cannot be bound."""
    if not isinstance(name, str) or not oracledb.is_qualified_sql_name(name):
        raise OracleDBQueryError(f"Invalid SQL name: {name!r}")
    return name.strip()


def _column(name: str) -> str:
    if not isinstance(name, str) or not oracledb.is_simple_sql_name(name):
        raise OracleDBQueryError(f"Invalid column name: {name!r}")
    return name.strip()


def _columns(names: Sequence[str] | Mapping[str, Any]) -> list[str]:
    if isinstance(names, str):
        raise OracleDBQueryError("Columns must be a list of names, not a string")
    if not names:
        raise OracleDBQueryError("At least one column is required")
    return [_column(name) for name in names]


def _require_where(where_clause: str, action: str) -> str:
    if not where_clause or not where_clause.strip():
        raise OracleDBQueryError(
            f"{action} requires a WHERE clause; use '1 = 1' to affect every row"
        )
    return where_clause


_NOT_BINDS = re.compile(r"'(?:[^']|'')*'|\"[^\"]*\"|--[^\n]*|/\*.*?\*/", re.DOTALL)
_BIND = re.compile(r":\s*([A-Za-z][\w$#]*)")


def _bind_names(sql: str) -> set[str]:
    """Upper-case names of the bind variables used in a SQL fragment."""
    return {name.upper() for name in _BIND.findall(_NOT_BINDS.sub(" ", sql))}


def _select_sql(
    table: str,
    where_clause: str = "",
    fetch_size: int | None = None,
    columns: Sequence[str] | None = None,
    order_by: str | None = None,
    offset: int | None = None,
) -> str:
    selected = ", ".join(_columns(columns)) if columns is not None else "*"
    sql = f"SELECT {selected} FROM {_table(table)}"
    if where_clause:
        sql += f" WHERE {where_clause}"
    if order_by:
        sql += f" ORDER BY {order_by}"
    if offset is not None and int(offset) > 0:
        sql += f" OFFSET {int(offset)} ROWS"
    if fetch_size is not None and int(fetch_size) > 0:
        sql += f" FETCH FIRST {int(fetch_size)} ROWS ONLY"
    return sql


# Values are bound with generated names (c0, c1, ...) because a column name is
# not always a legal bind name: ":COMMENT" and ":DATE" raise ORA-01745.


def _insert_sql(table: str, data: Mapping[str, Any]) -> tuple[str, Row]:
    columns = _columns(data)
    binds = {f"c{i}": value for i, value in enumerate(data.values())}
    placeholders = ", ".join(f":{name}" for name in binds)
    return f"INSERT INTO {_table(table)} ({', '.join(columns)}) VALUES ({placeholders})", binds


def _insert_many_sql(
    table: str, rows: Sequence[Mapping[str, Any]]
) -> tuple[str, list[list[Any]]]:
    keys = list(rows[0])
    columns = _columns(keys)
    expected = set(keys)
    values = []
    for number, row in enumerate(rows):
        if set(row) != expected:
            raise OracleDBQueryError(f"Row {number} does not have the same columns as row 0")
        values.append([row[key] for key in keys])
    placeholders = ", ".join(f":{i}" for i in range(1, len(keys) + 1))
    return f"INSERT INTO {_table(table)} ({', '.join(columns)}) VALUES ({placeholders})", values


def _update_sql(
    table: str,
    data: Mapping[str, Any],
    where_clause: str,
    where_params: Mapping[str, Any] | None,
) -> tuple[str, Row]:
    columns = _columns(data)
    _require_where(where_clause, "update()")
    binds = dict(where_params or {})
    supplied = {name.upper() for name in binds}

    # The WHERE clause may also refer to a value in data: ("id = :id", no params)
    used = _bind_names(where_clause)
    for key, value in data.items():
        if key.upper() in used and key.upper() not in supplied:
            binds[key] = value

    # Separate names, so that SET and WHERE can use the same column with
    # different values
    prefix = "set_"
    while any(name.startswith(prefix.upper()) for name in used | supplied):
        prefix += "x_"
    assignments = []
    for i, (column, value) in enumerate(zip(columns, data.values())):
        assignments.append(f"{column} = :{prefix}{i}")
        binds[f"{prefix}{i}"] = value
    return f"UPDATE {_table(table)} SET {', '.join(assignments)} WHERE {where_clause}", binds


def _delete_sql(table: str, where_clause: str) -> str:
    return f"DELETE FROM {_table(table)} WHERE {_require_where(where_clause, 'delete()')}"


def _merge_sql(
    table: str, data: Mapping[str, Any], key_columns: Sequence[str]
) -> tuple[str, Row]:
    columns = _columns(data)
    keys = {name.upper() for name in _columns(key_columns)}
    missing = keys - {name.upper() for name in columns}
    if missing:
        raise OracleDBQueryError(f"Key columns missing from data: {', '.join(sorted(missing))}")

    binds = {f"c{i}": value for i, value in enumerate(data.values())}
    source = dict(zip(columns, binds))
    matches = " AND ".join(f"tgt.{c} = src.{s}" for c, s in source.items() if c.upper() in keys)
    updates = ", ".join(f"tgt.{c} = src.{s}" for c, s in source.items() if c.upper() not in keys)
    sql = (
        f"MERGE INTO {_table(table)} tgt "
        f"USING (SELECT {', '.join(f':{s} AS {s}' for s in binds)} FROM dual) src "
        f"ON ({matches})"
    )
    if updates:
        sql += f" WHEN MATCHED THEN UPDATE SET {updates}"
    sql += (
        f" WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) "
        f"VALUES ({', '.join(f'src.{s}' for s in binds)})"
    )
    return sql, binds


# Longest value that MERGE accepts as a plain bind (ORA-01461 beyond it)
_MAX_PLAIN_BIND = 32767


def _large_binds(binds: Mapping[str, Any]) -> dict[str, Any]:
    """LOB type of the values that MERGE only accepts as temporary LOBs."""
    types = {}
    for name, value in binds.items():
        if isinstance(value, str) and len(value.encode()) > _MAX_PLAIN_BIND:
            types[name] = oracledb.DB_TYPE_CLOB
        elif isinstance(value, (bytes, bytearray)) and len(value) > _MAX_PLAIN_BIND:
            types[name] = oracledb.DB_TYPE_BLOB
    return types


def _batches(rows: Sequence[Any], size: int | None) -> Iterator[Sequence[Any]]:
    # Not the batch_size of Cursor.executemany(): with it, rowcount only covers
    # the last batch
    if size is None:
        yield rows
        return
    if size < 1:
        raise OracleDBQueryError("batch_size must be at least 1")
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


_TABLE_EXISTS_SQL = """
SELECT COUNT(*) AS count
FROM user_tables
WHERE table_name = UPPER(:table_name)
"""

_TABLE_COLUMNS_SQL = """
SELECT column_name, data_type, nullable, data_default
FROM user_tab_columns
WHERE table_name = UPPER(:table_name)
ORDER BY column_id
"""


def _return_dicts(cursor: Any) -> None:
    """Make a cursor that has just run a query return its rows as dictionaries."""
    if cursor.description is None:
        raise OracleDBQueryError(
            "The statement returns no rows; use execute_non_query() for DML and DDL"
        )
    columns = [column[0] for column in cursor.description]
    cursor.rowfactory = lambda *values: dict(zip(columns, values))


def _own_statement(query: Any, purpose: str) -> Any:
    # Data frames and pipelines go wrong with a cached statement that has
    # already fetched LOBs or numbers in another way, and an output type handler
    # does not help: data frames ignore it, and with it a pipeline can wait
    # forever (oracledb 26.2). A text that nothing else uses avoids the problem.
    # type(query) also covers t-strings
    return query + type(query)(f" /* {purpose} */")


def _convert_dataframe(frame: Any, output: str) -> Any:
    if output == "oracledb":
        return frame
    try:
        import pyarrow

        table = pyarrow.table(frame)
        return table if output == "pyarrow" else table.to_pandas()
    except ImportError as e:
        raise OracleDBConfigError(f"output={output!r} needs an optional package: {e}") from e


def _check_dataframe_output(output: str) -> None:
    if output not in {"oracledb", "pyarrow", "pandas"}:
        raise OracleDBQueryError(f"Invalid output: {output!r} (use oracledb, pyarrow or pandas)")


def _new_pool(create_pool: Any, config: OracleDBConfig, method: str) -> Any:
    try:
        return create_pool(**config.pool_arguments(method))
    except (TypeError, ValueError) as e:
        raise OracleDBConfigError(f"Invalid connection settings: {e}") from e


# Settings that would otherwise follow a connection to its next user
_CONNECTION_SETTINGS = ("autocommit", "call_timeout", "inputtypehandler", "outputtypehandler")


def _save_settings(connection: Any) -> dict[str, Any]:
    return {name: getattr(connection, name) for name in _CONNECTION_SETTINGS}


def _restore_settings(connection: Any, settings: Mapping[str, Any]) -> None:
    try:
        for name, value in settings.items():
            setattr(connection, name, value)
    except oracledb.Error as e:
        # Closed by the caller, or lost: the pool will not use it again
        logger.debug("Connection settings not restored: %s", e)


def _pool_stats(pool: Any) -> dict[str, int]:
    if pool is None:
        return {"opened": 0, "busy": 0, "idle": 0, "min": 0, "max": 0}
    opened, busy = pool.opened, pool.busy
    return {
        "opened": opened,
        "busy": busy,
        "idle": max(opened - busy, 0),
        "min": pool.min,
        "max": pool.max,
    }


def _connection_info(config: OracleDBConfig, method: str | None, pool: Any) -> dict[str, str]:
    return {
        "connection_method": method or "unknown",
        "pool_status": "active" if pool else "inactive",
        "pool_size": f"{config.min_pool_size}-{config.max_pool_size}" if pool else "N/A",
    }


# ---------------------------------------------------------------------------
# Operations
# ---------------------------------------------------------------------------


class _Operations:
    """
    Query and CRUD methods, shared by OracleDBLib and OracleDBTransaction.

    Subclasses decide where the connection comes from and whether each
    statement is committed on its own.
    """

    config: OracleDBConfig

    def _session(self):
        """Return a context manager that yields the connection to use."""
        raise NotImplementedError

    def _after_write(self, connection: oracledb.Connection) -> None:
        raise NotImplementedError

    @contextmanager
    def _cursor(self, context: str) -> Iterator[tuple[oracledb.Connection, oracledb.Cursor]]:
        with self._session() as connection:
            try:
                with connection.cursor() as cursor:
                    if connection.outputtypehandler is None:
                        cursor.outputtypehandler = self.config.output_type_handler
                    yield connection, cursor
            except oracledb.Error as e:
                raise _wrap_error(e, context) from e

    # Queries

    def execute_query(self, query: str, params: Params = None) -> list[Row]:
        """
        Execute a SELECT query and return results as list of dictionaries

        CLOB and BLOB columns are returned as str and bytes.

        Args:
            query: SQL SELECT query. On Python 3.14+ a t-string also works, and
                its values are bound: t"SELECT * FROM users WHERE id = {user_id}"
            params: Query parameters

        Returns:
            List of dictionaries with column names as keys
        """
        with self._cursor("Query execution failed") as (_, cursor):
            cursor.execute(query, params, **self.config.fetch_arguments())
            _return_dicts(cursor)
            return cursor.fetchall()

    def execute_single_query(self, query: str, params: Params = None) -> Row | None:
        """
        Execute a SELECT query and return single result as dictionary

        Returns:
            Dictionary with column names as keys or None if no result
        """
        with self._cursor("Query execution failed") as (_, cursor):
            cursor.execute(query, params, **self.config.fetch_arguments())
            _return_dicts(cursor)
            return cursor.fetchone()

    def stream(self, query: str, params: Params = None, batch_size: int = 1000) -> Iterator[Row]:
        """
        Yield the rows of a SELECT query one at a time, with constant memory use

        A connection stays busy until the iteration ends.

        Args:
            query: SQL SELECT query
            params: Query parameters
            batch_size: Rows fetched per network round trip
        """
        with self._cursor("Query execution failed") as (_, cursor):
            cursor.arraysize = batch_size
            cursor.prefetchrows = batch_size
            cursor.execute(query, params, **self.config.fetch_arguments())
            _return_dicts(cursor)
            yield from cursor

    def fetch_dataframe(self, query: str, params: Params = None, output: str = "pandas") -> Any:
        """
        Execute a SELECT query and return a data frame (Apache Arrow based)

        Args:
            query: SQL SELECT query
            params: Query parameters
            output: "pandas" (needs pandas and pyarrow), "pyarrow", or
                "oracledb" for the driver's own object, which any library that
                supports the Arrow PyCapsule interface can read
        """
        _check_dataframe_output(output)
        with self._cursor("Query execution failed") as (connection, _):
            frame = connection.fetch_df_all(
                _own_statement(query, "data frame"), params, fetch_decimals=self.config.fetch_decimals
            )
        return _convert_dataframe(frame, output)

    # Statements

    def execute_non_query(self, query: str, params: Params = None) -> int:
        """
        Execute INSERT, UPDATE, DELETE queries

        Returns:
            Number of affected rows
        """
        with self._cursor("Query execution failed") as (connection, cursor):
            cursor.execute(query, params)
            affected = cursor.rowcount
            self._after_write(connection)
            return affected

    def execute_batch(
        self,
        query: str,
        params_list: Sequence[Any],
        batch_size: int | None = None,
    ) -> int:
        """
        Execute batch operations (multiple INSERT/UPDATE/DELETE)

        All rows are in one transaction, even with batch_size.

        Args:
            query: SQL query
            params_list: List of parameter dictionaries or sequences
            batch_size: Rows sent per round trip (optional, for large lists)

        Returns:
            Total number of affected rows
        """
        if not params_list:
            return 0
        with self._cursor("Batch execution failed") as (connection, cursor):
            affected = 0
            for batch in _batches(params_list, batch_size):
                cursor.executemany(query, batch)
                affected += cursor.rowcount
            self._after_write(connection)
            return affected

    def call_procedure(self, name: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> list[Any]:
        """
        Call a PL/SQL procedure

        Args:
            name: Procedure name, such as "my_package.my_procedure"
            params: Positional (sequence) or named (dictionary) parameters

        Returns:
            The positional parameters, with OUT and IN OUT values updated
        """
        positional, named = _split_call_params(params)
        with self._cursor("Procedure call failed") as (connection, cursor):
            result = cursor.callproc(_table(name), positional, named)
            self._after_write(connection)
            return result

    def call_function(
        self,
        name: str,
        return_type: Any,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """
        Call a PL/SQL function

        Args:
            name: Function name
            return_type: Python type (int, str, ...) or oracledb.DB_TYPE_*
            params: Positional (sequence) or named (dictionary) parameters
        """
        positional, named = _split_call_params(params)
        with self._cursor("Function call failed") as (connection, cursor):
            result = cursor.callfunc(_table(name), return_type, positional, named)
            self._after_write(connection)
            return result

    # CRUD Operations

    def create(self, table: str, data: Mapping[str, Any]) -> int:
        """
        Insert a new record

        Args:
            table: Table name
            data: Dictionary with column names as keys

        Returns:
            Number of affected rows
        """
        return self.execute_non_query(*_insert_sql(table, data))

    def create_returning(
        self, table: str, data: Mapping[str, Any], returning: str, return_type: Any = int
    ) -> Any:
        """
        Insert a new record and return a column generated by the database

        Args:
            table: Table name
            data: Dictionary with column names as keys
            returning: Column to return, such as an identity column
            return_type: Python type (int, str, ...) or oracledb.DB_TYPE_*
        """
        sql, binds = _insert_sql(table, data)
        sql += f" RETURNING {_column(returning)} INTO :returned"
        with self._cursor("Query execution failed") as (connection, cursor):
            returned = cursor.var(return_type)
            cursor.execute(sql, {**binds, "returned": returned})
            value = returned.getvalue()[0]
            self._after_write(connection)
            return value

    def create_many(
        self, table: str, rows: Sequence[Mapping[str, Any]], batch_size: int | None = None
    ) -> int:
        """
        Insert many records in one transaction

        Args:
            table: Table name
            rows: Dictionaries that all have the same keys
            batch_size: Rows sent per round trip (optional, for large lists)

        Returns:
            Number of inserted rows
        """
        if not rows:
            return 0
        sql, values = _insert_many_sql(table, rows)
        return self.execute_batch(sql, values, batch_size)

    def upsert(self, table: str, data: Mapping[str, Any], key_columns: Sequence[str]) -> int:
        """
        Update the record with these keys, or insert it if there is none (MERGE)

        Args:
            table: Table name
            data: Dictionary with column names as keys, key columns included
            key_columns: Columns that identify the record

        Returns:
            Number of affected rows
        """
        sql, binds = _merge_sql(table, data, key_columns)
        with self._cursor("Query execution failed") as (connection, cursor):
            for name, lob_type in _large_binds(binds).items():
                binds[name] = connection.createlob(lob_type, binds[name])
            cursor.execute(sql, binds)
            affected = cursor.rowcount
            self._after_write(connection)
            return affected

    def read(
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
        """
        Read records from table

        ``where_clause`` and ``order_by`` become part of the SQL text: never
        build them from user input, use ``params`` for values.

        Args:
            table: Table name
            where_clause: WHERE clause (without WHERE keyword)
            params: Query parameters
            fetch_size: Maximum number of records to return (None or 0: all)
            columns: Columns to return (default: all)
            order_by: ORDER BY clause (without ORDER BY keywords)
            offset: Number of records to skip; use it with order_by
        """
        sql = _select_sql(table, where_clause, fetch_size, columns, order_by, offset)
        return self.execute_query(sql, params)

    def read_one(
        self,
        table: str,
        where_clause: str = "",
        params: Params = None,
        *,
        columns: Sequence[str] | None = None,
        order_by: str | None = None,
    ) -> Row | None:
        """
        Read single record from table

        Returns:
            Dictionary or None if no record found
        """
        sql = _select_sql(table, where_clause, 1, columns, order_by)
        return self.execute_single_query(sql, params)

    def update(
        self,
        table: str,
        data: Mapping[str, Any],
        where_clause: str,
        where_params: Mapping[str, Any] | None = None,
    ) -> int:
        """
        Update records

        The same name may appear in ``data`` and ``where_params`` with
        different values: they do not overwrite each other.

        Args:
            table: Table name
            data: Dictionary with column names as keys for SET clause
            where_clause: WHERE clause (without WHERE keyword), required
            where_params: Parameters for WHERE clause

        Returns:
            Number of affected rows
        """
        return self.execute_non_query(*_update_sql(table, data, where_clause, where_params))

    def delete(self, table: str, where_clause: str, params: Params = None) -> int:
        """
        Delete records

        Args:
            table: Table name
            where_clause: WHERE clause (without WHERE keyword), required
            params: Query parameters

        Returns:
            Number of affected rows
        """
        return self.execute_non_query(_delete_sql(table, where_clause), params)

    # Schema introspection

    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists in the current user's schema"""
        result = self.execute_single_query(_TABLE_EXISTS_SQL, {"table_name": table_name})
        return bool(result and result["COUNT"] > 0)

    def get_table_columns(self, table_name: str) -> list[Row]:
        """Get name, type, nullability and default of each column of a table"""
        return self.execute_query(_TABLE_COLUMNS_SQL, {"table_name": table_name})


def _split_call_params(
    params: Sequence[Any] | Mapping[str, Any] | None,
) -> tuple[list[Any], dict[str, Any]]:
    if params is None:
        return [], {}
    if isinstance(params, Mapping):
        return [], dict(params)
    return list(params), {}


class OracleDBTransaction(_Operations):
    """
    Operations that are committed or rolled back together.

    Created by ``OracleDBLib.transaction()``.
    """

    def __init__(self, config: OracleDBConfig, connection: oracledb.Connection):
        self.config = config
        self._connection: oracledb.Connection | None = connection

    @contextmanager
    def _session(self) -> Iterator[oracledb.Connection]:
        yield self.connection

    def _after_write(self, connection: oracledb.Connection) -> None:
        pass  # committed when the transaction ends

    @property
    def connection(self) -> oracledb.Connection:
        """The underlying connection, for features this class does not cover."""
        if self._connection is None:
            raise OracleDBError("The transaction has already ended")
        return self._connection


class OracleDBLib(_Operations):
    """
    Oracle Autonomous Database Library.

    Supports TLS (no wallet) and mTLS (wallet) connections with automatic
    detection, connection pooling, CRUD helpers, transactions, streaming, bulk
    loading, data frames and PL/SQL calls. Instances can be shared by threads.

    Example:
        >>> with OracleDBLib() as db:
        ...     users = db.read('users', 'age > :min_age', {'min_age': 25})
        ...     with db.transaction() as tx:
        ...         tx.create('users', {'name': 'John'})
        ...         tx.update('stats', {'total': 1}, 'id = :id', {'id': 7})

    Attributes:
        config (OracleDBConfig): Settings in use
        pool: Oracle connection pool instance
        connection_method (str): Configured connection method (auto, tls, mtls)
        active_connection_method (str): Method in use (tls, mtls)
    """

    def __init__(
        self,
        config: OracleDBConfig | None = None,
        *,
        env_file: str | os.PathLike | None = None,
        **overrides: Any,
    ):
        """
        Connect to the database.

        Args:
            config: Complete configuration (default: environment variables)
            env_file: Read settings from this .env file
            **overrides: Any OracleDBConfig field, such as max_pool_size=10

        Raises:
            OracleDBConfigError: If the configuration is missing or invalid
            OracleDBConnectionError: If the database cannot be reached
        """
        self.pool: oracledb.ConnectionPool | None = None
        self.active_connection_method: str | None = None
        self.config = _resolve_config(config, env_file, overrides)
        self.connection_method = self.config.connection_method
        self._create_pool()

    def _create_pool(self) -> None:
        """Try each configured method until a connection really works."""
        methods = self.config.methods()
        for method in methods:
            pool = None
            try:
                logger.info("Connecting to Oracle Database using %s...", method)
                pool = _new_pool(oracledb.create_pool, self.config, method)
                # create_pool() connects in the background and does not report
                # failures, so check with a real connection
                with pool.acquire() as connection:
                    connection.ping()
            except oracledb.Error as e:
                if pool is not None:
                    _close_quietly(pool, force=True)
                if method == methods[-1] or _is_auth_error(e):
                    raise _wrap_error(
                        e, f"Failed to create connection pool ({method})", OracleDBConnectionError
                    ) from e
                logger.warning("%s connection failed, trying the next method: %s", method, e)
            else:
                self.pool = pool
                self.active_connection_method = method
                logger.info("Connection pool created using %s", method)
                return

    @contextmanager
    def get_connection(self) -> Iterator[oracledb.Connection]:
        """
        Context manager for safe database connection handling.

        The connection always goes back to the pool. Nothing is committed
        automatically: call ``commit()``, or use ``transaction()``. Changes to
        autocommit, call_timeout and the type handlers end with the block.

        Your own cursors return LOB objects: read them inside the block, or set
        ``cursor.outputtypehandler = db.config.output_type_handler``.

        Raises:
            OracleDBError: If no connection is available, or for any driver
                error raised in the block

        Example:
            >>> with db.get_connection() as conn:
            ...     with conn.cursor() as cursor:
            ...         cursor.execute("SELECT 1 FROM DUAL")
        """
        if self.pool is None:
            raise OracleDBConnectionError("The connection pool is closed")
        try:
            # The pool itself checks idle connections (pool_ping_interval), so
            # there is no need for a ping round trip every time
            connection = self.pool.acquire()
        except oracledb.Error as e:
            raise _wrap_error(e, "Database connection error", OracleDBConnectionError) from e
        settings: dict[str, Any] = {}
        try:
            settings = _save_settings(connection)
            if self.config.call_timeout > 0:
                connection.call_timeout = self.config.call_timeout
            yield connection
        except BaseException as e:
            try:
                connection.rollback()
            except oracledb.Error as rollback_error:
                logger.warning("Rollback failed: %s", rollback_error)
            if isinstance(e, oracledb.Error):
                raise _wrap_error(e, "Database connection error") from e
            raise
        finally:
            _restore_settings(connection, settings)
            _close_quietly(connection)

    def _session(self):
        return self.get_connection()

    def _after_write(self, connection: oracledb.Connection) -> None:
        connection.commit()

    @contextmanager
    def transaction(self) -> Iterator[OracleDBTransaction]:
        """
        Run several operations as one: commit at the end, roll back on error.

        Use the yielded object inside the block. Calls on the library itself
        use another connection and are committed separately.

        Example:
            >>> with db.transaction() as tx:
            ...     tx.update('accounts', {'balance': 50}, 'id = :id', {'id': 1})
            ...     tx.create('movements', {'account_id': 1, 'amount': -50})
        """
        with self.get_connection() as connection:
            connection.autocommit = False  # a session_callback may have set it
            tx = OracleDBTransaction(self.config, connection)
            try:
                yield tx
                connection.commit()
            finally:
                tx._connection = None

    def bulk_load(
        self,
        table: str,
        data: Any,
        columns: Sequence[str] | None = None,
        batch_size: int | None = None,
    ) -> None:
        """
        Load a large amount of data with Oracle Direct Path Load

        Much faster than INSERT for big data sets. The driver commits the data
        by itself, so it cannot be part of a transaction.

        Args:
            table: Table name, optionally with its schema
            data: List of dictionaries, list of sequences, or a data frame
                with Arrow support (pandas, polars, pyarrow, ...)
            columns: Column names in data order (optional for dictionaries)
            batch_size: Rows sent per round trip (optional)
        """
        parts = [_dictionary_name(part) for part in _split_name(_table(table))]
        if len(parts) > 2:
            raise OracleDBQueryError("bulk_load() accepts TABLE or SCHEMA.TABLE")
        if isinstance(data, (list, tuple)):
            if not data:
                return
            if isinstance(data[0], Mapping):
                columns = list(columns or data[0])
                try:
                    data = [[row[name] for name in columns] for row in data]
                except KeyError as e:
                    raise OracleDBQueryError(f"A row has no column {e}") from e
        if columns is None:
            raise OracleDBQueryError("columns is required unless data is a list of dictionaries")
        names = [_dictionary_name(name) for name in _columns(columns)]
        options = {} if batch_size is None else {"batch_size": batch_size}

        with self._cursor("Bulk load failed") as (connection, cursor):
            if len(parts) == 2:
                schema = parts[0]
            elif connection.username:
                schema = connection.username.upper()
            else:  # with a token the driver may not know the user name
                schema = cursor.execute("SELECT USER FROM dual").fetchone()[0]
            connection.direct_path_load(schema, parts[-1], names, data, **options)

    def get_connection_info(self) -> dict[str, str]:
        """
        Get information about the current connection.

        Returns:
            Dictionary with connection method and status
        """
        return _connection_info(self.config, self.active_connection_method, self.pool)

    def get_pool_stats(self) -> dict[str, int]:
        """Get the number of opened, busy and idle connections, and the limits"""
        return _pool_stats(self.pool)

    def health_check(self) -> dict[str, Any]:
        """
        Check the database with a round trip. Never raises for a database error.

        Returns:
            Dictionary with healthy, latency_ms, error and pool. The latency
            includes the wait for a free connection.
        """
        start = time.perf_counter()
        error = None
        try:
            with self.get_connection() as connection:
                connection.ping()
        except OracleDBError as e:
            error = str(e)
        return {
            "healthy": error is None,
            "latency_ms": round((time.perf_counter() - start) * 1000, 2),
            "error": error,
            "pool": self.get_pool_stats(),
        }

    def close(self, force: bool = False) -> None:
        """
        Close the connection pool

        Args:
            force: Close even if some connections are still in use
        """
        if self.pool is None:
            return
        try:
            self.pool.close(force=force)
        except oracledb.Error as e:
            raise _wrap_error(e, "Failed to close the pool", OracleDBConnectionError) from e
        self.pool = None
        self.active_connection_method = None
        logger.info("Connection pool closed")

    def __enter__(self) -> OracleDBLib:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        # Do not hide the original exception behind a "pool is busy" one
        self.close(force=exc_type is not None)


def _close_quietly(resource: Any, **options: Any) -> None:
    try:
        resource.close(**options)
    except oracledb.Error as e:
        logger.warning("Close failed: %s", e)


def _split_name(name: str) -> list[str]:
    """Split SCHEMA.TABLE, ignoring dots inside quotes."""
    if "@" in _NOT_BINDS.sub("", name):
        raise OracleDBQueryError("Database links are not supported here")
    return [part.strip() for part in re.findall(r'"[^"]*"|[^."]+', name) if part.strip()]


def _dictionary_name(name: str) -> str:
    """Name as stored in the data dictionary: unquoted names are upper case."""
    return name[1:-1] if name.startswith('"') else name.upper()

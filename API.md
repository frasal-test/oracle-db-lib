# API Reference

Every public class, method and setting of `oracle_db_lib.py` (synchronous) and
`oracle_db_async.py` (asyncio). For installation and a first example see [README.md](README.md).

* [Which file do I need?](#which-file-do-i-need)
* [Method overview](#method-overview)
* [Connection and pool](#connection-and-pool)
* [Queries](#queries)
* [Statements and PL/SQL](#statements-and-plsql)
* [CRUD](#crud)
* [Bulk loading](#bulk-loading)
* [Transactions](#transactions)
* [Schema](#schema)
* [Configuration](#configuration)
* [Errors](#errors)

## Which file do I need?

| Module | Class | Use it for | Files to copy |
| --- | --- | --- | --- |
| `oracle_db_lib` | `OracleDBLib` | Scripts, threads, normal programs | `oracle_db_lib.py` |
| `oracle_db_async` | `AsyncOracleDBLib` | FastAPI and other asyncio code | both files |

## Method overview

"Tx" marks the methods that are also available on the object returned by `transaction()`.
In the asyncio class, `await` everything marked with ⏳.

| Method | Purpose | Sync | Async | Tx |
| --- | --- | :-: | :-: | :-: |
| `open` | Connect | in the constructor | ⏳ | |
| `close` | Close the pool | ✓ | ⏳ | |
| `get_connection` | Use a driver connection directly | `with` | `async with` | |
| `get_connection_info` | Connection method and pool size | ✓ | ✓ | |
| `get_pool_stats` | Opened, busy and idle connections | ✓ | ✓ | |
| `health_check` | Check the database | ✓ | ⏳ | |
| `transaction` | Commit or roll back as one | `with` | `async with` | |
| `execute_query` | SELECT, all rows | ✓ | ⏳ | ✓ |
| `execute_single_query` | SELECT, first row | ✓ | ⏳ | ✓ |
| `execute_queries` | Several SELECTs in one round trip | | ⏳ | |
| `stream` | SELECT, one row at a time | `for` | `async for` | ✓ |
| `fetch_dataframe` | SELECT into a data frame | ✓ | ⏳ | ✓ |
| `execute_non_query` | INSERT, UPDATE, DELETE, DDL | ✓ | ⏳ | ✓ |
| `execute_batch` | One statement, many parameter sets | ✓ | ⏳ | ✓ |
| `call_procedure` | PL/SQL procedure | ✓ | ⏳ | ✓ |
| `call_function` | PL/SQL function | ✓ | ⏳ | ✓ |
| `create` | Insert a row | ✓ | ⏳ | ✓ |
| `create_returning` | Insert a row, get a generated value | ✓ | ⏳ | ✓ |
| `create_many` | Insert many rows | ✓ | ⏳ | ✓ |
| `upsert` | Update or insert | ✓ | ⏳ | ✓ |
| `read` | Read rows, with pagination | ✓ | ⏳ | ✓ |
| `read_one` | Read one row | ✓ | ⏳ | ✓ |
| `update` | Update rows | ✓ | ⏳ | ✓ |
| `delete` | Delete rows | ✓ | ⏳ | ✓ |
| `bulk_load` | Direct Path Load | ✓ | | |
| `table_exists` | Does a table exist? | ✓ | ⏳ | ✓ |
| `get_table_columns` | Columns of a table | ✓ | ⏳ | ✓ |

The signatures below are those of the synchronous class; the asyncio ones are the same.

**Common rules**

* Rows are dictionaries. Oracle returns unquoted names in upper case: `row["NAME"]`.
* `CLOB` and `BLOB` columns are returned as `str` and `bytes`. This does not cover cursors of your
  own (see `get_connection()`) or the results of `call_function()`.
* Outside `transaction()`, every write is committed on its own.
* `params` are bound, so they are safe for user input. `where_clause`, `order_by` and `query`
  are SQL text: never build them from user input. Table and column names are checked.

## Connection and pool

### `OracleDBLib(config=None, *, env_file=None, **overrides)`

Connects at once, and raises if the database cannot be reached. `AsyncOracleDBLib` takes the
same arguments, but connects with `async with` or `open()`.

```python
db = OracleDBLib()                                   # environment and .env
db = OracleDBLib(env_file="reporting.env")           # another file
db = OracleDBLib(max_pool_size=10, call_timeout=5000)  # single settings
db = OracleDBLib(OracleDBConfig(user="app", password=pw, host=h, service=s))
```

Attributes: `config`, `pool` (the driver's pool), `connection_method` (configured) and
`active_connection_method` (in use: `"tls"` or `"mtls"`).

With `auto`, TLS is tried first and then mTLS. Wrong credentials are not tried twice, so that
the account is not locked.

### `open()` — asyncio only

Creates the pool and returns the object itself. Does nothing if it is already open.

### `close(force=False)`

Closes the pool. With connections still in use it raises, unless `force=True`.

### `get_connection()`

Context manager with a driver connection, for anything the library does not cover. **Nothing is
committed automatically**; on an exception it rolls back.

```python
with db.get_connection() as conn:
    with conn.cursor() as cursor:
        cursor.execute("ALTER SESSION SET NLS_LANGUAGE = ITALIAN")
```

Changes to `autocommit`, `call_timeout`, `inputtypehandler` and `outputtypehandler` end with the
block. Other session changes, such as `current_schema`, stay on the connection: undo them yourself.

Cursors created here, or from `tx.connection`, return `CLOB` and `BLOB` as LOB objects: call
`.read()` **inside** the block. If the same SQL has already run on that connection through the
library, the driver may return `str` or `bytes` instead. To always get those:

```python
with db.get_connection() as conn, conn.cursor() as cursor:
    cursor.outputtypehandler = db.config.output_type_handler
    text, = cursor.execute("SELECT NOTE FROM DOCUMENTS WHERE ID = :id", {"id": 1}).fetchone()
```

A driver error in the block is raised as `Database connection error: ORA-...`, even when only the
SQL is wrong: rely on the exception class and on `code`, not on the text.

### `get_connection_info() -> dict`

`{'connection_method': 'mtls', 'pool_status': 'active', 'pool_size': '1-5'}`

### `get_pool_stats() -> dict`

`{'opened': 2, 'busy': 1, 'idle': 1, 'min': 1, 'max': 5}`

### `health_check() -> dict`

`{'healthy': True, 'latency_ms': 12.4, 'error': None, 'pool': {...}}`. A database error is
reported in `error`, not raised.

## Queries

### `execute_query(query, params=None) -> list[dict]`

```python
db.execute_query("SELECT * FROM EMPLOYEES WHERE DEPT_ID = :id", {"id": 10})
db.execute_query(t"SELECT * FROM EMPLOYEES WHERE DEPT_ID = {dept}")  # Python 3.14+
```

### `execute_single_query(query, params=None) -> dict | None`

The first row, or `None`.

### `execute_queries(queries) -> list[list[dict]]` — asyncio only

Runs independent SELECTs in one pipeline: one round trip on Oracle Database 23ai or later.

```python
users, orders = await db.execute_queries([
    "SELECT * FROM USERS",
    ("SELECT * FROM ORDERS WHERE STATUS = :s", {"s": "SHIPPED"}),
])
```

### `stream(query, params=None, batch_size=1000)`

Yields one row at a time, for results too large for memory. A connection stays busy until the
loop ends.

```python
for row in db.stream("SELECT * FROM LOGS"):
    process(row)
```

### `fetch_dataframe(query, params=None, output="pandas")`

`output` is `"pandas"` (needs pandas and pyarrow), `"pyarrow"` or `"oracledb"` (the driver's own
object, readable by any library that supports Arrow).

## Statements and PL/SQL

### `execute_non_query(query, params=None) -> int`

INSERT, UPDATE, DELETE or DDL. Returns the affected rows.

### `execute_batch(query, params_list, batch_size=None) -> int`

Runs a statement once per set of parameters, in a single transaction. `batch_size` limits the
rows sent per round trip.

```python
db.execute_batch("UPDATE USERS SET AGE = :age WHERE ID = :id",
                 [{"age": 30, "id": 1}, {"age": 41, "id": 2}])
```

### `call_procedure(name, params=None) -> list`

`params` is a list (positional) or a dictionary (named). Returns the positional parameters, with
OUT values updated.

### `call_function(name, return_type, params=None)`

```python
total = db.call_function("BILLING.TOTAL", float, [2026])
```

## CRUD

### `create(table, data) -> int`

```python
db.create("USERS", {"NAME": "Alice", "AGE": 30})
```

### `create_returning(table, data, returning, return_type=int)`

```python
user_id = db.create_returning("USERS", {"NAME": "Alice"}, "ID")
```

### `create_many(table, rows, batch_size=None) -> int`

Inserts dictionaries that all have the same keys, in one transaction.

### `upsert(table, data, key_columns) -> int`

Updates the row with these keys, or inserts it (MERGE).

```python
db.upsert("SETTINGS", {"NAME": "theme", "VALUE": "dark"}, ["NAME"])
```

### `read(table, where_clause="", params=None, fetch_size=None, *, columns=None, order_by=None, offset=None) -> list[dict]`

```python
db.read("ORDERS", "STATUS = :s", {"s": "SHIPPED"},
        fetch_size=20, offset=40, order_by="ORDER_ID", columns=["ORDER_ID", "TOTAL"])
```

`fetch_size=None` or `0` returns every row. Use `offset` together with `order_by`.

### `read_one(table, where_clause="", params=None, *, columns=None, order_by=None) -> dict | None`

### `update(table, data, where_clause, where_params=None) -> int`

The WHERE clause is required; `"1 = 1"` affects every row. A column can be in both `data` and
`where_params`:

```python
db.update("ORDERS", {"STATUS": "DONE"}, "STATUS = :status", {"status": "OPEN"})
```

### `delete(table, where_clause, params=None) -> int`

The WHERE clause is required, as for `update()`.

## Bulk loading

### `bulk_load(table, data, columns=None, batch_size=None)` — synchronous only

Direct Path Load, for large data sets. `data` is a list of dictionaries, a list of sequences or
a data frame; the last two need `columns`. The driver commits by itself, so it cannot be part of
a transaction.

```python
db.bulk_load("SALES", dataframe, columns=["ID", "AMOUNT"])
```

## Transactions

### `transaction()`

Commits at the end of the block, or rolls everything back on any exception.

```python
with db.transaction() as tx:            # async with, in the asyncio class
    tx.update("ACCOUNTS", {"BALANCE": 50}, "ID = :id", {"id": 1})
    tx.create("MOVEMENTS", {"ACCOUNT_ID": 1, "AMOUNT": -50})
```

Use `tx`, not `db`, inside the block: calls on `db` are committed separately. `tx` is an
`OracleDBTransaction` (or `AsyncOracleDBTransaction`); `tx.connection` is the driver connection.
DDL statements such as `CREATE TABLE` always commit, in Oracle, what came before them.

## Schema

### `table_exists(table_name) -> bool`

Looks in the current user's schema; upper and lower case are the same.

### `get_table_columns(table_name) -> list[dict]`

Rows with `COLUMN_NAME`, `DATA_TYPE`, `NULLABLE` and `DATA_DEFAULT`.

## Configuration

### `OracleDBConfig`

Immutable settings, with secrets hidden from `repr()`. Every field can also be passed by name to
`OracleDBLib` and `AsyncOracleDBLib`.

| Field | Variable | Default | Meaning |
| --- | --- | --- | --- |
| `user` | `DB_USER` | | Required, unless a token is used |
| `password` | `DB_PASSWORD` | | Required, unless a token is used |
| `connection_method` | `DB_CONNECTION_METHOD` | `auto` | `auto`, `tls` or `mtls` |
| `host` | `DB_HOST` | | TLS: host |
| `port` | `DB_PORT` | `1522` | TLS: port |
| `service` | `DB_SERVICE` | | TLS: service name |
| `protocol` | `DB_PROTOCOL` | `tcps` | `tcp` is unencrypted: local databases only |
| `dsn` | `DB_DSN` | | mTLS: alias in the wallet's `tnsnames.ora`, or a connect string |
| `wallet_dir` | `DB_WALLET_DIR` | | mTLS: unzipped wallet folder |
| `wallet_password` | `DB_WALLET_PASSWORD` | | mTLS: wallet password, needed only if the key in `ewallet.pem` is encrypted |
| `min_pool_size` | `DB_MIN_POOL_SIZE` | `1` | Connections always open |
| `max_pool_size` | `DB_MAX_POOL_SIZE` | `5` | Maximum connections |
| `pool_increment` | `DB_POOL_INCREMENT` | `1` | Connections added at a time |
| `pool_timeout` | `DB_POOL_TIMEOUT` | `30` | Seconds an idle connection is kept |
| `pool_wait_timeout` | `DB_POOL_WAIT_TIMEOUT` | `0` | Milliseconds to wait for a free connection, `0` = forever |
| `pool_max_lifetime` | `DB_POOL_MAX_LIFETIME` | `0` | Seconds before a connection is replaced, `0` = never |
| `pool_ping_interval` | `DB_POOL_PING_INTERVAL` | `60` | Idle seconds before a connection is checked |
| `connect_timeout` | `DB_CONNECT_TIMEOUT` | wallet, or `20` | Seconds to wait for the network |
| `retry_count` | `DB_RETRY_COUNT` | wallet, or `0` | Connection retries |
| `retry_delay` | `DB_RETRY_DELAY` | wallet, or `1` | Seconds between retries |
| `call_timeout` | `DB_CALL_TIMEOUT` | `0` | Milliseconds per database round trip, `0` = no limit |
| `statement_cache_size` | `DB_STATEMENT_CACHE_SIZE` | driver default | Statements cached per connection |
| `fetch_decimals` | `DB_FETCH_DECIMALS` | driver default | `true`: `NUMBER` as `decimal.Decimal` |
| `pool_options` | | `{}` | Other arguments of `oracledb.create_pool()` |

With mTLS, `connect_timeout`, `retry_count` and `retry_delay` come from the wallet's `tnsnames.ora` unless you set
them: a value of yours wins over the alias. The fields are `None` when not set.

With `access_token`, `token_auth` or `extra_auth_params` in `pool_options`, `user` and `password`
are not sent. If the token needs a user name, put `user` in `pool_options` too.

### `OracleDBConfig.from_env(env_file=None, **overrides)`

Precedence, from the strongest: `overrides`, `env_file`, environment variables, the default `.env`.

`env_file` replaces the default `.env`: a value missing from it can come from the environment
variables, but never from the default file.

Other members, used by the library itself: `methods()`, `pool_arguments(method)`,
`fetch_arguments()`, `output_type_handler`, `has_tls`, `has_mtls` and `uses_token`.

## Errors

All are subclasses of `OracleDBError`, and the driver exception is in `__cause__`.

| Exception | When |
| --- | --- |
| `OracleDBConfigError` | Missing or invalid settings, or wrong `create_pool()` arguments |
| `OracleDBConnectionError` | Database unreachable, or connection lost |
| `OracleDBTimeoutError` | Call timeout, or no free connection in time (also a connection error) |
| `OracleDBQueryError` | SQL or PL/SQL error, or invalid arguments |
| `OracleDBIntegrityError` | Constraint violated (also a query error) |

Attributes: `code` (`"ORA-00001"`), `is_recoverable` and `offset` (position in the SQL text).

```python
try:
    db.create("USERS", {"EMAIL": email})
except OracleDBIntegrityError:
    print("Email already registered")
except OracleDBError as e:
    print(e.code, e)
```

The library logs to `oracle_db_lib` and `oracle_db_async`, and leaves the logging setup to the
application.

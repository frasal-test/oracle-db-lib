# 🏛️ Oracle Autonomous Database Library (`oracle_db_lib.py`)

## 📖 Table of Contents

* [Overview](#overview)
* [✨ Features](#-features)
* [📦 Installation](#-installation)
* [⚙️ Environment Configuration (.env)](#️-environment-configuration-env)

  * [Example `.env` file](#example-env-file)
* [⚡ Quickstart](#-quickstart)
* [🧰 Usage Example](#-usage-example)
* [🧱 Class & Method Reference](#-class--method-reference)

  * [Initialization](#-initialization)
  * [Connection Management](#️-connection-management)
  * [Query Execution Methods](#️-query-execution-methods)
  * [CRUD Shortcuts](#️-crud-shortcuts)
  * [Schema Introspection](#️-schema-introspection)
* [⚡ Async Version](#-async-version)
* [⬆️ Upgrading from v1](#️-upgrading-from-v1)
* [🧩 Error Handling](#-error-handling)
* [✅ Best Practices](#-best-practices)
* [🧾 License](#-license)

---

## Overview

The **OracleDBLib** is a robust, high-level Python library that simplifies interaction with **Oracle Autonomous Databases**.
It supports **TLS (Easy Connect)** and **mTLS (wallet-based)** connections with **automatic detection and fallback**, connection pooling, and comprehensive CRUD utilities.

The library provides a unified and Pythonic interface for managing connections, executing queries, and performing schema introspection — all while handling authentication securely through environment variables.

---

## ✨ Features

* 🔐 **Automatic TLS/mTLS connection detection**
* 🔄 **Connection pooling** for high performance and efficient resource management
* 🧩 **Full CRUD support** (`create`, `read`, `update`, `delete`)
* ⚙️ **Query helpers** for single, multiple, and batch executions
* 🧠 **Schema introspection** (`table_exists`, `get_table_columns`)
* 🪶 **Context-managed connections** (safe resource cleanup)
* 🧱 **Environment-based configuration** (via `.env`)
* 🧯 **Consistent error handling** via `OracleDBError` and its subclasses
* 🔁 **Transactions**, **upsert**, streaming, pagination and PL/SQL calls
* 🚀 **Bulk loading** (Direct Path Load) and **data frames** (Apache Arrow)
* ⚡ **Asyncio version** in `oracle_db_async.py`

---

## 📦 Installation

```bash
pip install git+https://github.com/frasal-test/oracle-db-lib.git@v2.1.0
```

Without `@v2.1.0` you get the latest code of the `main` branch.

Or copy `oracle_db_lib.py` into your project (and `oracle_db_async.py` for asyncio), then:

```bash
pip install -r requirements.txt
```

Requires **Python 3.10+**, **oracledb 26.2+** and **python-dotenv 1.2.4+**.
`fetch_dataframe()` also needs `pandas` and `pyarrow` for its default output.

Run the tests (no database needed) with `pip install pytest` and `pytest tests`.
To check the connection to your own database, without changing any data, run
`python tests/live_check.py --help`.

**[API.md](API.md) lists every class, method and setting of both modules.**

---

## ⚙️ Environment Configuration (.env)

The library automatically loads configuration values from a `.env` file located in your project directory.
The file is only read: `os.environ` is not changed, and variables already set there win over the file.
Start from [.env-example](.env-example), and never commit your `.env` or your wallet:

```bash
cp .env-example .env
```

### Example `.env` file

```env
# --- Authentication ---
DB_USER=admin
DB_PASSWORD=SuperSecretPassword123

# --- TLS (no wallet) ---
DB_HOST=myadb.example.oraclecloud.com
DB_PORT=1522
DB_SERVICE=myadb_high
# tcps (default) is encrypted; use tcp only for a local database without TLS
DB_PROTOCOL=tcps

# --- mTLS (wallet-based) ---
DB_DSN=myadb_tp
DB_WALLET_DIR=/path/to/Wallet_myadb/
# Not needed if the key in ewallet.pem is not encrypted
DB_WALLET_PASSWORD=MyWalletPassword

# --- Connection method ---
# Options: auto | tls | mtls
DB_CONNECTION_METHOD=auto

# --- Connection pool configuration ---
DB_MIN_POOL_SIZE=1
DB_MAX_POOL_SIZE=5
DB_POOL_INCREMENT=1
DB_POOL_TIMEOUT=30
```

Copy host, port and service from the connection string that the OCI console shows for
**TLS** authentication: the port can differ from the mTLS one. If the database only
accepts mTLS, TLS connections are refused by the listener.

### Optional settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `DB_POOL_WAIT_TIMEOUT` | `0` | Milliseconds to wait for a free connection (`0` = forever) |
| `DB_POOL_MAX_LIFETIME` | `0` | Seconds after which a connection is replaced (`0` = never) |
| `DB_POOL_PING_INTERVAL` | `60` | Idle seconds after which a connection is checked before use |
| `DB_CONNECT_TIMEOUT` | wallet, or `20` | Seconds to wait for the network connection |
| `DB_RETRY_COUNT` / `DB_RETRY_DELAY` | wallet, or `0` / `1` | Connection retries, and seconds between them |
| `DB_CALL_TIMEOUT` | `0` | Milliseconds allowed for each database round trip (`0` = no limit) |
| `DB_STATEMENT_CACHE_SIZE` | driver default | Statements cached per connection |
| `DB_FETCH_DECIMALS` | driver default | `true` returns `NUMBER` as `decimal.Decimal`, without rounding |

`DB_POOL_TIMEOUT` is how many seconds an **idle** connection is kept, not a query timeout.

With mTLS, timeout and retries that you do not set come from the wallet's `tnsnames.ora`. Oracle
Cloud wallets usually ask for 20 retries, 3 seconds apart: if the database is unreachable, the
constructor can wait for a minute or more. Set `DB_RETRY_COUNT=0` to fail at once.

> 💡 **Tip:**
> If you set `DB_CONNECTION_METHOD=auto`, the library will:
>
> 1. Try **TLS (no wallet)** connection first.
> 2. Fall back to **mTLS (wallet-based)** if TLS fails.

---

## ⚡ Quickstart

Here’s how to connect to your Oracle Autonomous Database and run your first query in less than 10 lines of code 👇

```python
from oracle_db_lib import OracleDBLib

# Initialize the library (auto-detects connection type)
db = OracleDBLib()

# Run a quick query
result = db.execute_query("SELECT 'Hello Oracle!' AS MESSAGE FROM DUAL")

print(result[0]["MESSAGE"])  # → Hello Oracle!

# Close the pool when done
db.close()
```

✅ That’s it!
The library automatically:

* Loads credentials from `.env`
* Detects the best connection mode (TLS or mTLS)
* Manages connection pooling and cleanup

---

## 🧰 Usage Example

```python
from oracle_db_lib import OracleDBLib, OracleDBError

try:
    db = OracleDBLib()

    # Read records
    users = db.read("USERS", "AGE > :min_age", {"min_age": 30})
    print(users)

    # Insert a new record
    db.create("USERS", {"NAME": "Alice", "EMAIL": "alice@example.com"})

    # Update existing records
    db.update("USERS", {"AGE": 31}, "NAME = :name", {"name": "Alice"})

    # Delete a record
    db.delete("USERS", "NAME = :name", {"name": "Alice"})

    # Fetch connection info
    print(db.get_connection_info())

    db.close()

except OracleDBError as e:
    print(f"Database error: {e}")
```

---

## 🧱 Class & Method Reference

### 🔧 Initialization

```python
db = OracleDBLib()
```

Automatically loads configuration, detects the best connection method, and initializes a connection pool.
The connection is tested at once, so a wrong configuration fails here and not at the first query.

```python
# Override single settings
db = OracleDBLib(max_pool_size=10, call_timeout=5000)

# A second database in the same process
# (this file replaces the default .env, so it must be complete)
other = OracleDBLib(env_file="reporting.env")

# Any other argument of oracledb.create_pool(), such as token authentication
db = OracleDBLib(pool_options={"access_token": get_token})
```

---

### ⚙️ Connection Management

#### `get_connection()`

Context manager that yields a valid Oracle connection.
Ensures automatic cleanup and rollback on error.

```python
with db.get_connection() as conn:
    cursor = conn.cursor()
    cursor.execute("SELECT 1 FROM DUAL")
```

#### `get_connection_info() -> Dict[str, str]`

Returns metadata about the active connection and pool.

Example:

```python
{
  'connection_method': 'tls',
  'pool_status': 'active',
  'pool_size': '1-5'
}
```

#### `transaction()`

Commits everything at the end of the block, or rolls everything back on any exception.
Use the yielded object: calls on `db` itself are committed separately.

```python
with db.transaction() as tx:
    tx.update("ACCOUNTS", {"BALANCE": 50}, "ID = :id", {"id": 1})
    tx.create("MOVEMENTS", {"ACCOUNT_ID": 1, "AMOUNT": -50})
```

#### `get_pool_stats() -> Dict[str, int]` and `health_check() -> Dict[str, Any]`

```python
db.get_pool_stats()  # {'opened': 2, 'busy': 1, 'idle': 1, 'min': 1, 'max': 5}
db.health_check()    # {'healthy': True, 'latency_ms': 12.4, 'error': None, 'pool': {...}}
```

#### `close(force=False)`

Closes the current connection pool and releases resources.

---

### 🧩 Query Execution Methods

#### `execute_query(query, params=None) -> List[Dict[str, Any]]`

Executes a **SELECT** query returning **multiple rows** as dictionaries.

```python
rows = db.execute_query("SELECT * FROM EMPLOYEES WHERE DEPT_ID = :id", {"id": 10})
```

#### `execute_single_query(query, params=None) -> Optional[Dict[str, Any]]`

Executes a **SELECT** query returning **one row**.

```python
employee = db.execute_single_query("SELECT * FROM EMPLOYEES WHERE ID = :id", {"id": 42})
```

`CLOB` and `BLOB` columns are returned as `str` and `bytes`. On Python 3.14+ a t-string can
replace SQL and parameters, and its values are bound:
`db.execute_query(t"SELECT * FROM EMPLOYEES WHERE ID = {employee_id}")`.

#### `stream(query, params=None, batch_size=1000)`

Yields one row at a time, for results too large for memory.

```python
for row in db.stream("SELECT * FROM LOGS"):
    process(row)
```

#### `fetch_dataframe(query, params=None, output="pandas")`

Returns a data frame: `"pandas"`, `"pyarrow"` or `"oracledb"` (the driver's own object).

#### `call_procedure(name, params=None)` and `call_function(name, return_type, params=None)`

```python
db.call_procedure("BILLING.CLOSE_MONTH", {"p_month": 12})
total = db.call_function("BILLING.TOTAL", float, [2026])
```

#### `execute_non_query(query, params=None) -> int`

Executes **INSERT**, **UPDATE**, or **DELETE** statements.

```python
rows_affected = db.execute_non_query("DELETE FROM LOGS WHERE CREATED_AT < SYSDATE - 30")
```

#### `execute_batch(query, params_list, batch_size=None) -> int`

Executes batch operations efficiently.

```python
batch_data = [
    {"name": "John", "email": "john@example.com"},
    {"name": "Jane", "email": "jane@example.com"}
]
db.execute_batch("INSERT INTO USERS (NAME, EMAIL) VALUES (:name, :email)", batch_data)
```

---

### 🗃️ CRUD Shortcuts

#### `create(table, data) -> int`

Insert a record.

```python
db.create("PRODUCTS", {"NAME": "Laptop", "PRICE": 899.99})
```

#### `create_returning(table, data, returning, return_type=int)`

Insert a record and return a generated column, such as an identity.

```python
product_id = db.create_returning("PRODUCTS", {"NAME": "Laptop"}, "ID")
```

#### `create_many(table, rows, batch_size=None) -> int`

Insert a list of dictionaries in one transaction.

#### `bulk_load(table, data, columns=None, batch_size=None)`

Direct Path Load, for large data sets. The data is committed by the driver itself, so it
cannot be part of a transaction.

```python
db.bulk_load("SALES", dataframe, columns=["ID", "AMOUNT"])
```

#### `upsert(table, data, key_columns) -> int`

Update the record, or insert it if it does not exist.

```python
db.upsert("SETTINGS", {"NAME": "theme", "VALUE": "dark"}, ["NAME"])
```

#### `read(table, where_clause="", params=None, fetch_size=None, *, columns=None, order_by=None, offset=None) -> List[Dict[str, Any]]`

Select multiple rows.

```python
db.read("ORDERS", "STATUS = :status", {"status": "SHIPPED"})

# Third page of 20
db.read("ORDERS", fetch_size=20, offset=40, order_by="ORDER_ID", columns=["ORDER_ID", "STATUS"])
```

#### `read_one(table, where_clause="", params=None, *, columns=None, order_by=None) -> Optional[Dict[str, Any]]`

Select a single record.

```python
db.read_one("ORDERS", "ORDER_ID = :id", {"id": 123})
```

#### `update(table, data, where_clause, where_params=None) -> int`

Update existing records.

```python
db.update("CUSTOMERS", {"CITY": "Rome"}, "COUNTRY = :country", {"country": "Italy"})
```

#### `delete(table, where_clause, params=None) -> int`

Delete records.

```python
db.delete("CUSTOMERS", "COUNTRY = :country", {"country": "Italy"})
```

---

### 🔍 Schema Introspection

#### `table_exists(table_name) -> bool`

Checks whether a table exists in the current schema.

```python
if db.table_exists("USERS"):
    print("Table exists")
```

#### `get_table_columns(table_name) -> List[Dict[str, Any]]`

Retrieves column metadata.

```python
columns = db.get_table_columns("USERS")
# Example output:
# [{'COLUMN_NAME': 'ID', 'DATA_TYPE': 'NUMBER', 'NULLABLE': 'N', 'DATA_DEFAULT': None}, ...]
```

---

## ⚡ Async Version

`AsyncOracleDBLib` has the same methods, to be awaited, for FastAPI and other asyncio
applications. It connects with `async with` or `open()`, not in the constructor.

```python
from oracle_db_async import AsyncOracleDBLib

async with AsyncOracleDBLib() as db:
    users = await db.read("USERS", "AGE > :min_age", {"min_age": 30})

    # Several queries in one round trip (Oracle Database 23ai or later)
    users, orders = await db.execute_queries([
        "SELECT * FROM USERS",
        ("SELECT * FROM ORDERS WHERE STATUS = :s", {"s": "SHIPPED"}),
    ])
```

`bulk_load()` is only in the synchronous class.

---

## ⬆️ Upgrading from v1

v1 was a single `oracle_db_lib.py` file copied into each project. Method names and parameters
are the same, so most calls need no change.

### Steps

1. Check that the project uses **Python 3.10+**.
2. Compare the methods of your local copy with [API.md](API.md): a copy may have been customized.
3. Install v2 and update the project's dependency file:
   `pip install git+https://github.com/frasal-test/oracle-db-lib.git@v2.1.0`
4. **Remove the old `oracle_db_lib.py` from the project** (keep a copy if it is not under version
   control). Python would import it instead of the installed one, and the project would silently
   stay on v1. If you prefer to copy files, overwrite it with the new one.
5. Go through the table below, then run the project's tests.
6. Check the connection, without writing to the database:

   ```bash
   python -c "from oracle_db_lib import OracleDBLib; print(OracleDBLib().health_check()['healthy'])"
   ```

There is no need to move to `AsyncOracleDBLib`, or to rewrite code that works.

### What changed

| Change | What to do |
| --- | --- |
| **TLS is now really used.** v1 opened an unencrypted TCP connection | For a local database without TLS, set `DB_PROTOCOL=tcp` |
| **The connection is tested by the constructor**, which raises if the database is unreachable. v1 could fail at the first query | Handle `OracleDBError` where the object is created |
| **Logging is not configured by the library** | To see its messages, call `logging.basicConfig(level=logging.INFO)` in your application |
| **`update()` and `delete()` require a WHERE clause** | Use `"1 = 1"` to affect every row |
| **Table and column names are checked** | For aliases (`"USERS u"`), joins or expressions, use `execute_query()` |
| **`CLOB` and `BLOB` values are `str` and `bytes`** in the results of the library's methods | Remove calls to `.read()` on them. **Keep them for your own cursors**, from `get_connection()` or `tx.connection`: those still return LOB objects, to be read before the connection is released. See [API.md](API.md#get_connection) |
| **`update()` keeps apart** a column used in both `data` and `where_params`. v1 wrote the WHERE value | Nothing, unless the code worked around it |
| **Settings moved to `db.config`** | `db.db_user` is `db.config.user`, `db.min_pool_size` is `db.config.min_pool_size`, and so on |
| **`DB_WALLET_DIR` has no default** | Set it if you use mTLS |
| **Importing the library does not change `os.environ`** (since 2.0.1). v1 copied the whole `.env` file into it | If your application reads its own variables from `.env`, call `load_dotenv()` itself |
| **Errors are subclasses of `OracleDBError`** | `except OracleDBError` still works. Replace checks such as `type(e).__name__ == "OracleDBError"` with `isinstance()` |
| **`get_connection()` does not ping every time**: the pool checks connections idle for `DB_POOL_PING_INTERVAL` seconds | Nothing. Set it to `0` to check every time |
| **Changes to `autocommit`, `call_timeout` and type handlers end with the `get_connection()` block** (since 2.1.0) | Set them in each block, or use `DB_CALL_TIMEOUT` |

Also worth checking:

* **No limit on the duration of a call**, as in v1. If your copy of v1 set one, for example
  10 seconds, set `DB_CALL_TIMEOUT=10000`: otherwise the protection is lost without any error.
* **Services that start before the database.** The constructor now raises, so the process may end
  and use up the restarts allowed by its manager (`StartLimitBurst` in systemd). Retry in the
  application, or allow more restarts.
* **Code that reads the text of errors.** An SQL error on your own cursor still reads
  `Database connection error: ORA-...`, as in v1, even if the connection is fine. To decide
  whether to retry, use the exception class, `e.code` and `e.is_recoverable`, not the text.
* **Settings added to your copy of v1**, such as a complete connect string in a variable of its own,
  are ignored without a warning. `DB_DSN` also accepts a connect string.

### From 2.0 to 2.1

* `env_file` replaces the default `.env` instead of completing it: values that are missing there
  only come from environment variables.
* `DB_CONNECT_TIMEOUT`, `DB_RETRY_COUNT` and `DB_RETRY_DELAY` win over the wallet's
  `tnsnames.ora`; before, they were ignored if the alias defined them.
* `config.connect_timeout`, `config.retry_count` and `config.retry_delay` are `None` when not set.
* Changes made to a connection inside `get_connection()` no longer reach its next user.
* Wrong `create_pool()` arguments raise `OracleDBConfigError` instead of `TypeError` or `ValueError`.

---

## 🧩 Error Handling

### `class OracleDBError(Exception)`

Base exception used throughout the library. It has `code` (such as `"ORA-00001"`),
`is_recoverable` and `offset`, and the driver exception is in `__cause__`.

| Subclass | When |
| --- | --- |
| `OracleDBConfigError` | Missing or invalid settings |
| `OracleDBConnectionError` | Database unreachable, or connection lost |
| `OracleDBTimeoutError` | Call timeout, or no free connection in time |
| `OracleDBQueryError` | SQL or PL/SQL error |
| `OracleDBIntegrityError` | Constraint violated |

Typical usage:

```python
try:
    db = OracleDBLib()
except OracleDBError as e:
    print(f"Database initialization failed: {e}")
```

---

## ✅ Best Practices

* Always close the pool using `db.close()` when done, or use `with OracleDBLib() as db:`.
* `where_clause` and `order_by` are SQL text: never build them from user input, pass values in `params`.
* Use context managers (`with db.get_connection():`) for safer connection handling.
* Store sensitive credentials **only** in `.env` files or secret managers.
* Threads can share one `OracleDBLib`; asyncio applications should use `AsyncOracleDBLib`.

---

## 🧾 License

This library is distributed under the **[MIT License](LICENSE)**.
Use freely for personal and commercial projects.


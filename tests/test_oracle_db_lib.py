"""
Tests that need no database: the driver's pool is replaced by a fake that
records what the library sends. Driver exceptions, name checks and argument
validation are the real ones.
"""

import asyncio
import decimal
import inspect
import logging
import os
import shutil
import subprocess
import sys
import time
from types import SimpleNamespace

import oracledb
import pytest

import oracle_db_lib as lib
from oracle_db_async import AsyncOracleDBLib
from oracle_db_lib import (
    OracleDBConfig,
    OracleDBConfigError,
    OracleDBConnectionError,
    OracleDBError,
    OracleDBIntegrityError,
    OracleDBLib,
    OracleDBQueryError,
    OracleDBTimeoutError,
)


def driver_error(message, code=0, cls=None):
    info = oracledb._Error(message, code=code)
    return (cls or info.exc_type)(info)


class FakeCursor:
    def __init__(self, server):
        self.server = server
        self.description = None
        self.rowcount = 0
        self.rowfactory = None
        self.outputtypehandler = None
        server.cursors.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, params=None, **options):
        self.server.log.append(("execute", sql, params, options))
        if self.server.error:
            raise self.server.error
        if sql.lstrip().upper().startswith("SELECT"):
            self.description = [(name,) for name in self.server.columns]
        else:
            self.rowcount = 1
        return self

    def executemany(self, sql, rows, **options):
        self.server.log.append(("executemany", sql, rows, options))
        self.rowcount = len(rows)

    def fetchall(self):
        make_row = self.rowfactory or (lambda *values: values)
        return [make_row(*row) for row in self.server.rows]

    def fetchone(self):
        rows = self.fetchall()
        return rows[0] if rows else None

    def __iter__(self):
        return iter(self.fetchall())

    def var(self, _type):
        class Var:
            def getvalue(self):
                return [42]

        return Var()

    def callproc(self, name, positional, named):
        self.server.log.append(("callproc", name, positional, named))
        return positional


class FakeConnection:
    username = "app"
    autocommit = False
    call_timeout = 0
    inputtypehandler = outputtypehandler = None

    def __init__(self, server):
        self.server = server

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def cursor(self):
        return FakeCursor(self.server)

    def ping(self):
        self.server.log.append(("ping",))

    def commit(self):
        self.server.log.append(("commit",))

    def rollback(self):
        self.server.log.append(("rollback",))

    def close(self):
        self.server.log.append(("release",))
        self.server.busy -= 1

    def createlob(self, lob_type, data):
        return ("lob", lob_type)

    def direct_path_load(self, *args, **options):
        self.server.log.append(("load", args, options))


class FakeServer:
    """Stands for both the pool and what is behind it."""

    def __init__(self):
        self.log, self.columns, self.rows = [], ["ID"], [(1,)]
        self.cursors = []
        self.connection = None  # set it to get the same connection every time
        self.error = None
        self.fail_methods = {}
        self.busy, self.opened, self.min, self.max = 0, 1, 1, 5
        self.attempts = []

    def create_pool(self, **arguments):
        # The real PoolParams rejects unknown or badly typed arguments
        create_only = {"dsn", "params"}
        oracledb.PoolParams(**{k: v for k, v in arguments.items() if k not in create_only})
        self.attempts.append(arguments)
        return self

    def acquire(self):
        method = "tls" if "host" in self.attempts[-1] else "mtls"
        if method in self.fail_methods:
            raise self.fail_methods[method]
        self.busy += 1
        return self.connection or FakeConnection(self)

    def close(self, force=False):
        self.log.append(("close pool", force))

    def names(self):
        return [entry[0] for entry in self.log]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for variable, _ in lib._ENV_FIELDS.values():
        monkeypatch.delenv(variable, raising=False)
    # Ignore the developer's own .env file
    monkeypatch.setattr(lib, "_default_env", dict)


@pytest.fixture
def server(monkeypatch):
    fake = FakeServer()
    monkeypatch.setattr(oracledb, "create_pool", fake.create_pool)
    return fake


TLS = dict(user="u", password="secret", host="h", service="s")


@pytest.fixture
def db(server):
    database = OracleDBLib(**TLS)
    server.log.clear()
    return database


# Configuration and connection


def test_tls_really_uses_tls(server):
    """v1 passed "host:port/service", which the driver reads as plain TCP."""
    old = oracledb.ConnectParams()
    old.parse_connect_string("h:1522/s")
    assert old.protocol == "tcp"

    OracleDBLib(**TLS, connection_method="tls")
    params = oracledb.PoolParams(**server.attempts[0])
    assert "PROTOCOL=tcps" in params.get_connect_string()


def test_environment_and_precedence(monkeypatch, tmp_path):
    monkeypatch.setenv("DB_USER", "env")
    monkeypatch.setenv("DB_PASSWORD", "p")
    monkeypatch.setenv("DB_PORT", "")
    env_file = tmp_path / "other.env"
    env_file.write_text("DB_USER=file\nDB_MAX_POOL_SIZE=9\nDB_FETCH_DECIMALS=true\n")

    assert OracleDBConfig.from_env().user == "env"
    config = OracleDBConfig.from_env(env_file, max_pool_size=7)
    assert (config.user, config.max_pool_size, config.port) == ("file", 7, 1522)
    assert config.fetch_decimals is True


def test_two_files_in_one_process(tmp_path):
    for name in ("alice", "bob"):
        (tmp_path / f"{name}.env").write_text(f"DB_USER={name}\nDB_PASSWORD=p\n")
    before = dict(os.environ)
    users = [OracleDBConfig.from_env(tmp_path / f"{name}.env").user for name in ("alice", "bob")]
    assert users == ["alice", "bob"]
    assert dict(os.environ) == before


def test_env_file_is_not_completed_by_the_default_file(monkeypatch, tmp_path):
    """The missing DB_HOST would be the host of another database."""
    monkeypatch.setattr(lib, "_default_env", lambda: {"DB_HOST": "other", "DB_SERVICE": "s"})
    path = tmp_path / "x.env"
    path.write_text("DB_USER=u\nDB_PASSWORD=p\n")
    assert OracleDBConfig.from_env(path).host is None
    assert OracleDBConfig.from_env(user="u", password="p").host == "other"


def test_home_directory_in_paths(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    (tmp_path / "x.env").write_text("DB_USER=u\nDB_PASSWORD=p\nDB_DSN=d\nDB_WALLET_DIR=~/w\n")
    (tmp_path / "w").mkdir()
    config = OracleDBConfig.from_env("~/x.env")
    assert (config.user, config.wallet_dir) == ("u", str(tmp_path / "w"))
    assert config.has_mtls


def _run_copy(tmp_path, module_env, cwd_env, **variables):
    """Import a copy of the library in a new process; return user, host, port."""
    app, cwd = tmp_path / "app", tmp_path / "cwd"
    app.mkdir()
    cwd.mkdir()
    shutil.copy(lib.__file__, app)
    (app / "main.py").write_text(
        "import os\n"
        "before = dict(os.environ)\n"
        "from oracle_db_lib import OracleDBConfig\n"
        "assert dict(os.environ) == before, 'changed by the import'\n"
        "c = OracleDBConfig.from_env()\n"
        "assert dict(os.environ) == before, 'changed by from_env()'\n"
        "print(c.user, c.host, c.port)\n")
    if module_env:
        (app / ".env").write_text(module_env)
    if cwd_env:
        (cwd / ".env").write_text(cwd_env)
    result = subprocess.run([sys.executable, str(app / "main.py")], cwd=cwd, text=True,
                            capture_output=True, env={**os.environ, **variables})
    assert result.returncode == 0, result.stderr
    return result.stdout.split()


def test_default_env_file_leaves_the_environment_alone(tmp_path):
    found = _run_copy(tmp_path, "DB_USER=module\nDB_PASSWORD=p\nDB_PORT=1\n",
                      "DB_USER=cwd\nDB_HOST=cwd\n", DB_PORT="2")
    assert found == ["module", "cwd", "2"]


def test_default_env_file_in_the_working_directory(tmp_path):
    assert _run_copy(tmp_path, None, "DB_USER=cwd\nDB_PASSWORD=p\n") == ["cwd", "None", "1522"]


def test_config_errors(monkeypatch):
    with pytest.raises(OracleDBConfigError, match="DB_USER"):
        OracleDBConfig.from_env()
    monkeypatch.setenv("DB_PORT", "abc")
    with pytest.raises(OracleDBConfigError, match="DB_PORT"):
        OracleDBConfig.from_env(**TLS)
    monkeypatch.delenv("DB_PORT")
    with pytest.raises(OracleDBConfigError, match="Unknown settings: hots"):
        OracleDBConfig.from_env(**TLS, hots="x")
    with pytest.raises(OracleDBConfigError, match="connection method"):
        OracleDBConfig.from_env(**TLS, connection_method="ssl")


def test_secrets_are_not_in_repr():
    config = OracleDBConfig(**TLS, wallet_password="w4llet", pool_options={"access_token": "t0ken"})
    assert not any(secret in repr(config) for secret in ("secret", "w4llet", "t0ken"))


def test_token_authentication_needs_no_password():
    OracleDBConfig(host="h", service="s", pool_options={"access_token": "t"})


def test_token_replaces_credentials_from_the_environment(server):
    OracleDBLib(**TLS, pool_options={"access_token": lambda refresh: ("t", "key")})
    assert not {"user", "password"} & set(server.attempts[0])
    assert "access_token" in server.attempts[0]


def test_auto_falls_back_to_mtls(server, tmp_path):
    server.fail_methods["tls"] = driver_error("DPY-6005: cannot connect to database")
    db = OracleDBLib(**TLS, dsn="x", wallet_dir=str(tmp_path), wallet_password="w")
    assert db.get_connection_info()["connection_method"] == "mtls"
    assert ("close pool", True) in server.log


def test_auto_does_not_retry_wrong_credentials(server, tmp_path):
    server.fail_methods["tls"] = driver_error("ORA-01017: invalid credentials", 1017)
    with pytest.raises(OracleDBConnectionError):
        OracleDBLib(**TLS, dsn="x", wallet_dir=str(tmp_path), wallet_password="w")
    assert len(server.attempts) == 1


def test_forced_method_reports_failure_at_once():
    """Real driver: create_pool() alone does not fail for an unreachable host."""
    with pytest.raises(OracleDBConnectionError) as info:
        OracleDBLib(user="u", password="p", host="127.0.0.1", port=1, service="s",
                    connection_method="tls")
    assert info.value.code == "DPY-6005"


def test_mtls_alias_is_read_from_the_wallet_directory(tmp_path):
    """Real driver: the alias resolves, then the connection is refused."""
    (tmp_path / "tnsnames.ora").write_text(
        "mydb = (DESCRIPTION=(ADDRESS=(PROTOCOL=tcp)(HOST=127.0.0.1)(PORT=1))"
        "(CONNECT_DATA=(SERVICE_NAME=s)))")
    with pytest.raises(OracleDBConnectionError) as info:
        OracleDBLib(user="u", password="p", dsn="mydb", wallet_dir=str(tmp_path),
                    wallet_password="w", connection_method="mtls")
    assert info.value.code == "DPY-6005"


ALIAS = ("mydb = (DESCRIPTION=(RETRY_COUNT=3)(RETRY_DELAY=1)(TRANSPORT_CONNECT_TIMEOUT=7)"
         "(ADDRESS=(PROTOCOL=tcp)(HOST=127.0.0.1)(PORT=1))(CONNECT_DATA=(SERVICE_NAME=s)))")


def _mtls(wallet, **settings):
    return dict(user="u", password="p", dsn="mydb", wallet_dir=str(wallet),
                connection_method="mtls", **settings)


def test_settings_win_over_the_wallet_alias(tmp_path):
    """Real driver: with the alias alone, three retries take three seconds."""
    (tmp_path / "tnsnames.ora").write_text(ALIAS)
    start = time.monotonic()
    with pytest.raises(OracleDBConnectionError) as info:
        OracleDBLib(**_mtls(tmp_path, retry_count=0))
    assert info.value.code == "DPY-6005"
    assert time.monotonic() - start < 2

    # Only the given setting changes
    arguments = OracleDBConfig(**_mtls(tmp_path, retry_count=0)).pool_arguments("mtls")
    params = arguments.pop("params")
    params.set(**arguments)
    assert (params.retry_count, params.retry_delay, params.tcp_connect_timeout) == (0, 1, 7)


def test_wallet_alias_is_used_when_nothing_is_set(tmp_path):
    arguments = OracleDBConfig(**_mtls(tmp_path)).pool_arguments("mtls")
    assert arguments["dsn"] == "mydb"
    assert not {"retry_count", "retry_delay", "tcp_connect_timeout"} & set(arguments)


def test_wallet_password_is_needed_only_for_an_encrypted_key(server, tmp_path):
    pem = tmp_path / "ewallet.pem"
    pem.write_text("-----BEGIN PRIVATE KEY-----")
    OracleDBLib(**_mtls(tmp_path))
    pem.write_text("-----BEGIN ENCRYPTED PRIVATE KEY-----")
    OracleDBLib(**_mtls(tmp_path, wallet_password="w"))
    OracleDBLib(**_mtls(tmp_path, pool_options={"wallet_password": "w"}))
    for method in ("mtls", "auto"):
        with pytest.raises(OracleDBConfigError, match="DB_WALLET_PASSWORD"):
            OracleDBLib(**{**_mtls(tmp_path), "connection_method": method})


@pytest.mark.parametrize("wrong", [{"pool_options": {"foo": 1}}, {"port": "abc"}])
def test_wrong_driver_arguments_are_configuration_errors(wrong):
    """Real driver, which raises TypeError and ValueError."""
    settings = {**TLS, "host": "127.0.0.1", **wrong}
    with pytest.raises(OracleDBConfigError, match="Invalid connection settings"):
        OracleDBLib(**settings)
    with pytest.raises(OracleDBConfigError, match="Invalid connection settings"):
        asyncio.run(AsyncOracleDBLib(**settings).open())


def test_import_leaves_root_logger_alone():
    assert "basicConfig" not in inspect.getsource(lib)
    assert any(isinstance(h, logging.NullHandler) for h in lib.logger.handlers)


# Queries and writes


def test_query_returns_dicts_and_fetches_lobs_as_text(db, server):
    server.columns, server.rows = ["ID", "NOTE"], [(1, "a"), (2, "b")]
    assert db.execute_query("SELECT * FROM t", {"x": 1}) == [
        {"ID": 1, "NOTE": "a"}, {"ID": 2, "NOTE": "b"}]
    assert server.log[0] == ("execute", "SELECT * FROM t", {"x": 1}, {"fetch_lobs": False})
    assert db.execute_single_query("SELECT 1 FROM t")["ID"] == 1
    assert list(db.stream("SELECT 1 FROM t"))[1]["NOTE"] == "b"
    assert server.busy == 0


@pytest.mark.parametrize("fetch_decimals, number", [
    (None, None), (True, decimal.Decimal), (False, oracledb.DB_TYPE_NUMBER)])
def test_types_do_not_depend_on_the_statement_cache(server, fetch_decimals, number):
    """fetch_lobs and fetch_decimals are ignored for a statement in the cache."""
    db = OracleDBLib(**TLS, fetch_decimals=fetch_decimals)
    db.execute_query("SELECT 1 FROM t")
    handler = server.cursors[-1].outputtypehandler
    cursor = SimpleNamespace(arraysize=5, var=lambda kind, arraysize: (kind, arraysize))

    def fetched_as(type_code):
        result = handler(cursor, SimpleNamespace(type_code=type_code))
        return result and result[0]

    assert fetched_as(oracledb.DB_TYPE_CLOB) is oracledb.DB_TYPE_LONG
    assert fetched_as(oracledb.DB_TYPE_NCLOB) is oracledb.DB_TYPE_LONG_NVARCHAR
    assert fetched_as(oracledb.DB_TYPE_BLOB) is oracledb.DB_TYPE_LONG_RAW
    assert fetched_as(oracledb.DB_TYPE_NUMBER) is number
    assert fetched_as(oracledb.DB_TYPE_VARCHAR) is None


def test_a_handler_set_on_the_connection_is_kept(db, server):
    with db.transaction() as tx:
        tx.connection.outputtypehandler = "mine"
        tx.read("t")
    assert server.cursors[-1].outputtypehandler is None


def test_dataframe_never_reuses_a_cached_statement(db, server):
    server.connection = FakeConnection(server)
    server.connection.fetch_df_all = lambda query, *_, **__: query
    assert db.fetch_dataframe("SELECT 1 FROM t", output="oracledb") != "SELECT 1 FROM t"


def test_query_without_result_set(db):
    with pytest.raises(OracleDBQueryError, match="returns no rows"):
        db.execute_query("DELETE FROM t")


def test_writes_commit(db, server):
    assert db.create("t", {"NAME": "x", "COMMENT_": None}) == 1
    assert server.log[0][1:3] == (
        "INSERT INTO t (NAME, COMMENT_) VALUES (:c0, :c1)", {"c0": "x", "c1": None})
    assert server.names() == ["execute", "commit", "release"]


def test_update_same_name_in_set_and_where(db, server):
    """v1 merged the two dictionaries: the row kept its old status."""
    db.update("t", {"status": "done"}, "status = :status", {"status": "open"})
    assert server.log[0][1:3] == (
        "UPDATE t SET status = :set_0 WHERE status = :status",
        {"status": "open", "set_0": "done"})


def test_update_where_uses_value_from_data(db, server):
    db.update("t", {"id": 1, "n": "x"}, "id = :ID AND k <> ':n'")
    assert server.log[0][2] == {"id": 1, "set_0": 1, "set_1": "x"}


def test_update_generated_names_never_collide(db, server):
    db.update("t", {"a": 1}, "b = :set_0", {"set_0": 2})
    assert server.log[0][1:3] == ("UPDATE t SET a = :set_x_0 WHERE b = :set_0",
                                  {"set_0": 2, "set_x_0": 1})


@pytest.mark.parametrize("call", [
    lambda db: db.update("t", {"a": 1}, ""),
    lambda db: db.delete("t", "  "),
    lambda db: db.create("t", {}),
    lambda db: db.read("t; DROP TABLE x"),
    lambda db: db.create("t", {"a) VALUES (1) --": 1}),
    lambda db: db.read("t", columns=["a, b"]),
    lambda db: db.read("t", columns="abc"),
    lambda db: db.upsert("t", {"a": 1}, ["b"]),
    lambda db: db.create_many("t", [{"a": 1}, {"b": 1}]),
])
def test_unsafe_or_wrong_input_never_reaches_the_database(db, server, call):
    with pytest.raises(OracleDBQueryError):
        call(db)
    assert server.log == []


def test_read_options(db, server):
    db.read("hr.t", "a = :a", {"a": 1}, 10, columns=["a", "b"], order_by="a DESC", offset=20)
    assert server.log[0][1] == (
        "SELECT a, b FROM hr.t WHERE a = :a ORDER BY a DESC OFFSET 20 ROWS "
        "FETCH FIRST 10 ROWS ONLY")
    server.log.clear()
    db.read_one("t")
    assert server.log[0][1] == "SELECT * FROM t FETCH FIRST 1 ROWS ONLY"


def test_upsert(db, server):
    db.upsert("t", {"ID": 1, "NAME": "x"}, ["id"])
    assert server.log[0][1] == (
        "MERGE INTO t tgt USING (SELECT :c0 AS c0, :c1 AS c1 FROM dual) src "
        "ON (tgt.ID = src.c0) WHEN MATCHED THEN UPDATE SET tgt.NAME = src.c1 "
        "WHEN NOT MATCHED THEN INSERT (ID, NAME) VALUES (src.c0, src.c1)")


def test_upsert_sends_large_values_as_lobs(db, server):
    """A real database refuses them as plain binds, with ORA-01461."""
    db.upsert("t", {"ID": 1, "A": "\u00e9" * 20000, "B": b"x" * 32768, "C": "x" * 32767}, ["ID"])
    binds = server.log[0][2]
    assert binds["c1"] == ("lob", oracledb.DB_TYPE_CLOB)
    assert binds["c2"] == ("lob", oracledb.DB_TYPE_BLOB)
    assert binds["c3"] == "x" * 32767


def test_batches(db, server):
    assert db.create_many("t", [{"a": 1, "b": 2}, {"b": 4, "a": 3}], batch_size=1) == 2
    sql = "INSERT INTO t (a, b) VALUES (:1, :2)"
    assert server.log == [("executemany", sql, [[1, 2]], {}), ("executemany", sql, [[3, 4]], {}),
                          ("commit",), ("release",)]
    server.log.clear()
    assert db.execute_batch("INSERT ...", []) == 0
    assert server.log == []


def test_create_returning(db, server):
    assert db.create_returning("t", {"a": 1}, "id") == 42
    assert server.log[0][1] == "INSERT INTO t (a) VALUES (:c0) RETURNING id INTO :returned"


def test_bulk_load(db, server):
    db.bulk_load("t", [{"a": 1, "b": 2}, {"b": 4, "a": 3}])
    assert server.log[0] == ("load", ("APP", "T", ["A", "B"], [[1, 2], [3, 4]]), {})
    server.log.clear()
    db.bulk_load('hr."My.T"', [(1,)], ["a"], batch_size=5)
    assert server.log[0] == ("load", ("HR", "My.T", ["A"], [(1,)]), {"batch_size": 5})


def test_bulk_load_when_the_driver_does_not_know_the_user(db, server):
    server.connection = FakeConnection(server)
    server.connection.username = None
    server.rows = [("TOKEN_USER",)]
    db.bulk_load("t", [{"a": 1}])
    assert server.log[1][1][:2] == ("TOKEN_USER", "T")


# Transactions and errors


CHANGED = dict(autocommit=True, call_timeout=60000, inputtypehandler=len, outputtypehandler=len)


def test_connection_settings_do_not_reach_the_next_user(db, server):
    connection = server.connection = FakeConnection(server)
    connection.call_timeout = 5  # as a session_callback may do

    def settings():
        return {name: getattr(connection, name) for name in CHANGED}

    before = settings()
    with db.get_connection() as conn:
        vars(conn).update(CHANGED)
    assert settings() == before
    with pytest.raises(ValueError), db.get_connection() as conn:
        vars(conn).update(CHANGED)
        raise ValueError
    assert settings() == before


def test_transaction_is_never_in_autocommit(db, server):
    server.connection = FakeConnection(server)
    server.connection.autocommit = True
    with db.transaction() as tx:
        assert tx.connection.autocommit is False


def test_connection_closed_by_the_caller():
    class Closed:
        def __setattr__(self, name, value):
            raise driver_error("DPY-1001: not connected to database", cls=oracledb.InterfaceError)

    lib._restore_settings(Closed(), CHANGED)


def test_transaction_commits_once(db, server):
    with db.transaction() as tx:
        tx.create("t", {"a": 1})
        tx.delete("t", "a = 2")
    assert server.names() == ["execute", "execute", "commit", "release"]
    with pytest.raises(OracleDBError, match="already ended"):
        tx.create("t", {"a": 1})


def test_transaction_rolls_back_on_any_exception(db, server):
    with pytest.raises(ValueError), db.transaction() as tx:
        tx.create("t", {"a": 1})
        raise ValueError
    assert server.names() == ["execute", "rollback", "release"]


@pytest.mark.parametrize("error, expected, code", [
    (driver_error("ORA-00001: unique constraint violated", 1), OracleDBIntegrityError, "ORA-00001"),
    (driver_error("ORA-00942: table does not exist", 942), OracleDBQueryError, "ORA-00942"),
    (driver_error("DPY-4024: call timeout of 5 ms exceeded"), OracleDBTimeoutError, "DPY-4024"),
    (driver_error("DPY-4011: the database closed the connection"), OracleDBConnectionError, None),
])
def test_error_types(db, server, error, expected, code):
    server.error = error
    with pytest.raises(expected) as info:
        db.execute_query("SELECT 1 FROM t")
    assert isinstance(info.value, OracleDBError)
    assert info.value.__cause__ is error
    assert code is None or info.value.code == code
    assert server.names() == ["execute", "rollback", "release"]


def test_health_check_and_close(db, server):
    assert db.health_check()["healthy"] is True
    db.close()
    db.close()
    assert db.health_check()["healthy"] is False
    with pytest.raises(OracleDBConnectionError, match="closed"):
        db.read("t")


def test_dataframe_conversion():
    pyarrow = pytest.importorskip("pyarrow")
    pytest.importorskip("pandas")
    frame = oracledb.from_arrow(pyarrow.table({"A": [1, 2]}))
    assert lib._convert_dataframe(frame, "oracledb") is frame
    assert lib._convert_dataframe(frame, "pyarrow")["A"].to_pylist() == [1, 2]
    assert list(lib._convert_dataframe(frame, "pandas")["A"]) == [1, 2]


# Async


def _async(function):
    async def wrapper(*args, **kwargs):
        return function(*args, **kwargs)

    return wrapper


class AsyncFakeCursor(FakeCursor):
    execute = _async(FakeCursor.execute)
    executemany = _async(FakeCursor.executemany)

    async def fetchall(self):
        return FakeCursor.fetchall(self)

    async def __aiter__(self):
        for row in FakeCursor.fetchall(self):
            yield row


class AsyncFakeConnection(FakeConnection):
    ping = _async(FakeConnection.ping)
    commit = _async(FakeConnection.commit)
    rollback = _async(FakeConnection.rollback)
    close = _async(FakeConnection.close)

    def cursor(self):
        return AsyncFakeCursor(self.server)

    # The driver's acquire() result can be awaited or used with "async with"
    def __await__(self):
        yield from ()
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()


class AsyncFakeServer(FakeServer):
    def acquire(self):
        self.busy += 1
        return self.connection or AsyncFakeConnection(self)

    close = _async(FakeServer.close)


def test_async(monkeypatch):
    server = AsyncFakeServer()
    monkeypatch.setattr(oracledb, "create_pool_async", server.create_pool)

    async def main():
        async with AsyncOracleDBLib(**TLS) as db:
            server.log.clear()
            assert await db.read("t") == [{"ID": 1}]
            assert [row async for row in db.stream("SELECT 1 FROM t")] == [{"ID": 1}]
            server.log.clear()
            async with db.transaction() as tx:
                await tx.create("t", {"a": 1})
                await tx.update("t", {"a": 1}, "a = :a", {"a": 2})
            assert server.names() == ["execute", "execute", "commit", "release"]
            server.log.clear()
            with pytest.raises(ValueError):
                async with db.transaction() as tx:
                    raise ValueError
            assert server.names() == ["rollback", "release"]
            assert (await db.health_check())["healthy"] is True

            connection = server.connection = AsyncFakeConnection(server)
            async with db.get_connection() as conn:
                vars(conn).update(CHANGED)
            assert not any(getattr(connection, name) for name in CHANGED)
            await db.read("t")
            assert server.cursors[-1].outputtypehandler == db.config.output_type_handler
            connection.autocommit = True
            async with db.transaction() as tx:
                assert tx.connection.autocommit is False

            # The real driver hangs with a handler and a cached statement
            async def run_pipeline(pipeline):
                assert connection.outputtypehandler is None
                assert pipeline.operations[0].statement != "SELECT 1 FROM t"
                return [SimpleNamespace(columns=[SimpleNamespace(name="ID")], rows=[(1,)])]

            connection.run_pipeline = run_pipeline
            assert await db.execute_queries(["SELECT 1 FROM t"]) == [[{"ID": 1}]]
        assert server.busy == 0

    asyncio.run(main())


def test_async_real_driver_failure():
    async def main():
        with pytest.raises(OracleDBConnectionError):
            await AsyncOracleDBLib(
                user="u", password="p", host="127.0.0.1", port=1, service="s",
                connection_method="tls",
            ).open()

    asyncio.run(main())


def test_async_has_the_same_methods():
    def public(cls):
        return {name for name in dir(cls) if not name.startswith("_")}

    assert public(OracleDBLib) - public(AsyncOracleDBLib) == {"bulk_load"}
    assert public(AsyncOracleDBLib) - public(OracleDBLib) == {"open", "execute_queries"}

"""SQL compute: the same numbers as source.py + measure.py, computed where the data is.

Only totals (and capped exports) come back to Python, so memory does not grow with the number of rows.

    source.yaml
      compute:
        engine: auto            # auto (duckdb when installed, else pandas) | duckdb | pandas
        memory_limit: 4GB       # optional; DuckDB's default is 80% of the machine's memory
        temp_directory: store/tmp   # where DuckDB spills when the limit is reached (relative to the workspace)
        threads: 4              # optional

The environment variable DSC_ENGINE overrides `engine` (used by scripts/compare_engines.py and the tests).

Engines:
  duckdb   production. Reads gold (Delta folders, Parquet or CSV) in place; spills to disk under its limit.
  sqlite   the tests' stand-in, built into Python: the same SQL on a database file, so the SQL path is
           checked against the pandas path without DuckDB.
  postgres / oracle / mysql   compute: {connection: <name in connections.yaml>, schema: <where gold is>}: the SQL
           runs in that database, over the gold tables the Pipeline published there (schema.yaml gold: publish).
           Views are kept as subqueries and lists as session-only tables, so only read rights and temporary
           tables are needed.
  pandas   the original in-memory code (source.py, measure.py), kept as the reference.

The SQL is built only from names in the validated configuration (always quoted) and from numbers and dates
the code makes; values a person typed (filters, limits, node lists) are passed as parameters.
"""
from __future__ import annotations

import itertools
import math
import re
import os
import sqlite3
import threading
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from .config import Config, ConfigError, split_ref
from .measure import OWN, ROWS, TOTAL, WINDOWS, Measurer, Measures
from .periods import windows
from .source import bridge, build_tree, join_plan

ENGINES = ("auto", "duckdb", "pandas", "sqlite")
SERVERS = ("postgres", "oracle", "mysql")         # compute: {connection: ...}: the numbers computed in that database


# ---------------------------------------------------------------------------------------------- settings
def _has_duckdb() -> bool:
    try:
        import duckdb  # noqa: F401
        return True
    except ImportError:
        return False


def engine_settings(cfg: Config) -> dict:
    s = dict(cfg.source.get("compute") or {})
    env = str(os.environ.get("DSC_ENGINE") or "").strip().lower()
    if s.get("connection") and env in ("", "connection"):
        return server_settings(cfg, s)
    if env == "connection":
        raise ConfigError("source.yaml: compute has no connection to compare with")
    eng = str(env or s.get("engine") or "auto").strip().lower()
    if eng not in ENGINES:
        raise ConfigError(f"source.yaml: compute.engine must be one of {', '.join(ENGINES)}")
    if eng == "auto":
        eng = "duckdb" if _has_duckdb() else "pandas"
    tmp = Path(s.get("temp_directory") or "store/tmp")
    tmp = tmp if tmp.is_absolute() else cfg.root / tmp
    return {"engine": eng, "memory_limit": s.get("memory_limit"), "threads": s.get("threads"),
            "temp_directory": str(tmp), "sqlite_path": s.get("sqlite_path")}


def server_settings(cfg: Config, s: dict) -> dict:
    """compute: {connection: <name in connections.yaml>, schema: <where the Pipeline published gold>}."""
    from . import connections
    entries = connections.load()
    name = str(s["connection"])
    if name not in entries:
        raise ConfigError(f"source.yaml compute: connection '{name}' is not in {connections.default_file()}")
    kind = str(entries[name].get("type", "")).lower()
    if kind not in SERVERS:
        raise ConfigError(f"source.yaml compute: '{name}' is a {kind or '?'} connection; numbers can be computed in "
                          f"{', '.join(SERVERS)} (or by duckdb / pandas on this PC)")
    return {"engine": kind, "connection": name, "schema": s.get("schema"), "entry": entries[name],
            "temp_directory": str(cfg.root / "store" / "tmp")}


def server_table(cfg: Config, t: str) -> str:
    """The database table a source.yaml table is read from: its `file:` without a file ending
    (fact_sales.csv.gz -> fact_sales), so one source.yaml serves files and a database alike."""
    name = str(cfg.tables[t].get("file", t))
    return re.sub(r"(\.csv\.gz|\.csv|\.parquet|\.gz)$", "", name, flags=re.I)


def server_columns(cfg: Config) -> dict:
    """{table: {column, ...}} of the published gold tables (and derived columns), read from the compute database."""
    src = SqlSource(cfg, engine_settings(cfg))
    src._connect()
    try:
        out = {}
        for t in cfg.tables:
            try:
                src._register_server(t)
                out[t] = set(src._vtypes[f"raw__{t}"])
            except ConfigError:
                out[t] = set()
        for name, d in (cfg.source.get("derived") or {}).items():
            if d.get("table") in out:
                out[d["table"]].add(name)
        return out
    finally:
        src.close()


# ---------------------------------------------------------------------------------------------- dialects
def q(name: str) -> str:
    """A quoted identifier."""
    return '"' + str(name).replace('"', '""') + '"'


def lit(v) -> str:
    """A literal from the configuration or the code (never from a person's question)."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return lit(str(v))
    if isinstance(v, (int, float, np.integer, np.floating)):
        f = float(v)
        if not math.isfinite(f):
            raise ConfigError(f"{v} is not a finite number")
        return repr(int(v)) if float(f).is_integer() and isinstance(v, (int, np.integer)) else repr(f)
    return "'" + str(v).replace("'", "''") + "'"


class DuckDB:
    name = "duckdb"

    @staticmethod
    def text(e: str, typ: str) -> str:
        """The value as pandas' .astype("string") writes it."""
        t = (typ or "").upper()
        if t.startswith("BOOL"):
            return f"(CASE WHEN {e} THEN 'True' WHEN NOT {e} THEN 'False' END)"
        if t.startswith("VARCHAR") or t in ("TEXT", "STRING"):
            return e
        if t == "DATE":
            return f"strftime({e}, '%Y-%m-%d')"
        return f"CAST({e} AS VARCHAR)"

    @staticmethod
    def num(e: str) -> str:
        return f"TRY_CAST({e} AS DOUBLE)"

    @staticmethod
    def to_date(e: str) -> str:
        return f"TRY_CAST(TRY_CAST({e} AS TIMESTAMP) AS DATE)"

    @staticmethod
    def month_start(e: str) -> str:
        return f"CAST(date_trunc('month', {e}) AS DATE)"

    @staticmethod
    def week_start(e: str) -> str:
        return f"CAST(date_trunc('week', {e}) AS DATE)"

    @staticmethod
    def fiscal_start(e: str, months: int, fy_start: int) -> str:
        """First day of the financial quarter (3) or year (12) of a date."""
        back = f"(((month({e}) - {int(fy_start)} + 12) % 12) % {int(months)})"
        return f"CAST(date_trunc('month', {e}) - to_months(CAST({back} AS INTEGER)) AS DATE)"

    @staticmethod
    def days_to(e: str, as_of: date) -> str:
        return f"date_diff('day', {e}, DATE {lit(as_of.isoformat())})"

    @staticmethod
    def date(d: date) -> str:
        return f"DATE {lit(pd.Timestamp(d).date().isoformat())}"


class SQLite:
    name = "sqlite"

    @staticmethod
    def text(e: str, typ: str) -> str:
        return e                                          # tables are loaded as text, as pandas reads CSV

    @staticmethod
    def num(e: str) -> str:
        return f"CAST({e} AS REAL)"

    @staticmethod
    def to_date(e: str) -> str:
        return f"date({e})"

    @staticmethod
    def month_start(e: str) -> str:
        return f"date({e}, 'start of month')"

    @staticmethod
    def week_start(e: str) -> str:
        return f"date({e}, 'weekday 0', '-6 days')"

    @staticmethod
    def fiscal_start(e: str, months: int, fy_start: int) -> str:
        back = f"(((CAST(strftime('%m', {e}) AS INTEGER) - {int(fy_start)} + 12) % 12) % {int(months)})"
        return f"date({e}, 'start of month', '-' || {back} || ' months')"

    @staticmethod
    def days_to(e: str, as_of: date) -> str:
        return f"CAST(julianday({lit(as_of.isoformat())}) - julianday({e}) AS INTEGER)"

    @staticmethod
    def date(d: date) -> str:
        return lit(pd.Timestamp(d).date().isoformat())


class Postgres:
    name = "postgres"

    @staticmethod
    def text(e: str, typ: str) -> str:
        t = (typ or "").upper()
        if t.startswith("BOOL"):
            return f"(CASE WHEN {e} THEN 'True' WHEN NOT {e} THEN 'False' END)"
        if t.startswith("VARCHAR") or t in ("TEXT", "STRING"):
            return e
        if t == "DATE":
            return f"to_char({e}, 'YYYY-MM-DD')"
        return f"CAST({e} AS TEXT)"

    @staticmethod
    def num(e: str) -> str:
        return f"CAST({e} AS DOUBLE PRECISION)"

    @staticmethod
    def to_date(e: str) -> str:
        return f"CAST({e} AS DATE)"

    @staticmethod
    def month_start(e: str) -> str:
        return f"CAST(date_trunc('month', {e}) AS DATE)"

    @staticmethod
    def week_start(e: str) -> str:
        return f"CAST(date_trunc('week', {e}) AS DATE)"

    @staticmethod
    def fiscal_start(e: str, months: int, fy_start: int) -> str:
        back = f"(((CAST(EXTRACT(MONTH FROM {e}) AS INTEGER) - {int(fy_start)} + 12) % 12) % {int(months)})"
        return f"CAST(date_trunc('month', {e}) - make_interval(months => {back}) AS DATE)"

    @staticmethod
    def days_to(e: str, as_of: date) -> str:
        return f"(DATE {lit(as_of.isoformat())} - CAST({e} AS DATE))"

    @staticmethod
    def date(d: date) -> str:
        return f"DATE {lit(pd.Timestamp(d).date().isoformat())}"

    @staticmethod
    def sample(inner: str, n: int, seed: int) -> str:
        return f"{inner} ORDER BY random() LIMIT {int(n)}"

    @staticmethod
    def limit(sql: str, n: int) -> str:
        return f"{sql} LIMIT {int(n)}"


class MySQL:
    name = "mysql"

    @staticmethod
    def text(e: str, typ: str) -> str:
        t = (typ or "").upper()
        if t.startswith("BOOL"):
            return f"(CASE WHEN {e} = 1 THEN 'True' WHEN {e} = 0 THEN 'False' END)"
        if t.startswith("VARCHAR") or t in ("TEXT", "STRING"):
            return e
        if t == "DATE":
            return f"DATE_FORMAT({e}, '%Y-%m-%d')"
        return f"CAST({e} AS CHAR)"

    @staticmethod
    def num(e: str) -> str:
        return f"CAST({e} AS DOUBLE)"

    @staticmethod
    def to_date(e: str) -> str:
        return f"CAST({e} AS DATE)"

    @staticmethod
    def month_start(e: str) -> str:
        return f"CAST(DATE_FORMAT({e}, '%Y-%m-01') AS DATE)"

    @staticmethod
    def week_start(e: str) -> str:
        return f"DATE_SUB(CAST({e} AS DATE), INTERVAL WEEKDAY({e}) DAY)"

    @staticmethod
    def fiscal_start(e: str, months: int, fy_start: int) -> str:
        back = f"(((MONTH({e}) - {int(fy_start)} + 12) % 12) % {int(months)})"
        return f"DATE_SUB(CAST(DATE_FORMAT({e}, '%Y-%m-01') AS DATE), INTERVAL {back} MONTH)"

    @staticmethod
    def days_to(e: str, as_of: date) -> str:
        return f"DATEDIFF(DATE {lit(as_of.isoformat())}, {e})"

    @staticmethod
    def date(d: date) -> str:
        return f"DATE {lit(pd.Timestamp(d).date().isoformat())}"

    @staticmethod
    def sample(inner: str, n: int, seed: int) -> str:
        return f"{inner} ORDER BY RAND({int(seed)}) LIMIT {int(n)}"

    @staticmethod
    def limit(sql: str, n: int) -> str:
        return f"{sql} LIMIT {int(n)}"


class Oracle:
    name = "oracle"

    @staticmethod
    def text(e: str, typ: str) -> str:
        t = (typ or "").upper()
        if t.startswith("VARCHAR") or t in ("TEXT", "STRING", "BOOLEAN"):   # true/false published as 'True'/'False'
            return e
        if t == "DATE":
            return f"TO_CHAR({e}, 'YYYY-MM-DD')"
        if t == "TIMESTAMP":
            return f"TO_CHAR({e}, 'YYYY-MM-DD HH24:MI:SS')"
        return f"TO_CHAR({e})"

    @staticmethod
    def num(e: str) -> str:
        return f"CAST({e} AS NUMBER)"

    @staticmethod
    def to_date(e: str) -> str:
        return f"TRUNC({e})"

    @staticmethod
    def month_start(e: str) -> str:
        return f"TRUNC({e}, 'MM')"

    @staticmethod
    def week_start(e: str) -> str:
        return f"TRUNC({e}, 'IW')"

    @staticmethod
    def fiscal_start(e: str, months: int, fy_start: int) -> str:
        back = f"MOD(MOD(EXTRACT(MONTH FROM {e}) - {int(fy_start)} + 12, 12), {int(months)})"
        return f"ADD_MONTHS(TRUNC({e}, 'MM'), -{back})"

    @staticmethod
    def days_to(e: str, as_of: date) -> str:
        return f"(DATE {lit(as_of.isoformat())} - TRUNC({e}))"

    @staticmethod
    def date(d: date) -> str:
        return f"DATE {lit(pd.Timestamp(d).date().isoformat())}"

    @staticmethod
    def sample(inner: str, n: int, seed: int) -> str:
        return f"{inner} ORDER BY ORA_HASH(ROWNUM, 4294967295, {int(seed)}) FETCH FIRST {int(n)} ROWS ONLY"

    @staticmethod
    def limit(sql: str, n: int) -> str:
        return f"{sql} FETCH FIRST {int(n)} ROWS ONLY"


DIALECTS = {"postgres": Postgres, "mysql": MySQL, "oracle": Oracle}


def group_by(d, keys: list[str]) -> str:
    """GROUP BY for select items written as "expression AS alias": by position, or (Oracle, which has no
    GROUP BY position) by the expressions themselves."""
    if not keys:
        return ""
    if d is Oracle:
        return " GROUP BY " + ", ".join(k.rsplit(" AS ", 1)[0] for k in keys)
    return " GROUP BY " + ", ".join(str(i + 1) for i in range(len(keys)))


def _placeholders(sql: str, kind: str) -> str:
    """? -> %s (postgres, mysql; and % -> %%) or :1, :2 ... (oracle), never inside quoted text or names."""
    from .rdb import _split_literals
    out, k = [], 0
    for lit_, text in _split_literals(sql):
        if kind in ("postgres", "mysql"):
            text = text.replace("%", "%%")
            if not lit_:
                text = text.replace("?", "%s")
        elif kind == "oracle" and not lit_:
            parts = text.split("?")
            buf = parts[0]
            for p_ in parts[1:]:
                k += 1
                buf += f":{k}" + p_
            text = buf
        out.append(text)
    return "".join(out)


_CANON = {"bigint": "BIGINT", "integer": "BIGINT", "int": "BIGINT", "smallint": "BIGINT",
          "double precision": "DOUBLE", "double": "DOUBLE", "real": "DOUBLE", "numeric": "DOUBLE",
          "decimal": "DOUBLE", "float": "DOUBLE", "binary_double": "DOUBLE", "boolean": "BOOLEAN",
          "date": "DATE", "datetime": "TIMESTAMP", "text": "VARCHAR", "varchar": "VARCHAR",
          "character varying": "VARCHAR", "longtext": "VARCHAR", "mediumtext": "VARCHAR", "char": "VARCHAR",
          "varchar2": "VARCHAR", "nvarchar2": "VARCHAR", "clob": "VARCHAR"}


def canon_type(kind: str, data_type: str, column_type: str = "", scale=None) -> str:
    t = str(data_type or "").lower()
    if kind == "mysql" and str(column_type or "").lower().startswith("tinyint(1)"):
        return "BOOLEAN"
    if t.startswith("timestamp"):
        return "TIMESTAMP"
    if kind == "oracle" and t == "number":
        return "BIGINT" if scale == 0 else "DOUBLE"
    if t == "tinyint":
        return "BIGINT"
    return _CANON.get(t, "VARCHAR")


def _cut(x: str, edges, labels) -> str:
    """pd.cut(x, edges, labels=labels, right=False) as SQL."""
    parts = []
    for lo, hi, lab in zip(edges[:-1], edges[1:], labels):
        conds = [f"{x} >= {lit(float(lo))}" if math.isfinite(float(lo)) else f"{x} IS NOT NULL",
                 f"{x} < {lit(float(hi))}" if math.isfinite(float(hi)) else "1=1"]
        parts.append(f"WHEN {' AND '.join(conds)} THEN {lit(str(lab))}")
    return f"(CASE {' '.join(parts)} END)"


# ---------------------------------------------------------------------------------------------- source
class SqlSource:
    """The data, read where it is. Same questions as source.Source, answered with SQL."""

    def __init__(self, cfg: Config, settings: dict):
        self.cfg, self.settings = cfg, settings
        self.d = DIALECTS.get(settings["engine"]) or (DuckDB if settings["engine"] == "duckdb" else SQLite)
        self.engine = self.d.name
        self.server = self.engine in SERVERS              # gold published there: the SQL runs in that database
        self._virtual: dict[str, str] = {}                # (servers) views kept as SQL text, used as subqueries
        self._vtypes: dict[str, dict] = {}                # (servers) their columns and types
        self.con = None
        self.fingerprint: dict[str, dict] = {}
        self.rows: dict[str, int] = {}
        self.types: dict[str, dict[str, str]] = {}           # table -> {column: type} of its final view
        self.as_of: date | None = None
        self.lock = threading.RLock()                         # one connection, used by one thread at a time
        self._seq = itertools.count()
        self._wide: dict = {}
        self._bridges: dict = {}

    # ------------------------------------------------------------------ connection and SQL
    def _connect(self):
        if self.server:
            return self._connect_server()
        tmp = Path(self.settings["temp_directory"])
        tmp.mkdir(parents=True, exist_ok=True)
        if self.d is DuckDB:
            import duckdb
            con = duckdb.connect()
            con.execute(f"SET temp_directory = {lit(str(tmp))}")
            if self.settings.get("memory_limit"):
                con.execute(f"SET memory_limit = {lit(str(self.settings['memory_limit']))}")
            if self.settings.get("threads"):
                con.execute(f"SET threads = {int(self.settings['threads'])}")
            con.execute("SET preserve_insertion_order = false")
        else:
            path = self.settings.get("sqlite_path") or str(tmp / "compute.sqlite")
            con = sqlite3.connect(path, check_same_thread=False)
            con.execute("PRAGMA temp_store = FILE")
        self.con = con

    def _connect_server(self):
        from . import connections
        try:
            con = connections.connect(self.settings["entry"], read_only=True)
        except connections.ConnectionError_ as e:
            raise ConfigError(f"compute: {e}") from e
        self.con = con
        schema = self.settings.get("schema")
        if self.engine in ("postgres", "oracle"):
            con.autocommit = True
        else:
            con.autocommit(True)
            self._server_run("SET SESSION sql_mode = 'ANSI'")    # "names" in double quotes, || joins text
        if self.engine == "oracle":
            try:
                import oracledb
                oracledb.defaults.fetch_lobs = False
            except Exception:                                    # noqa: BLE001
                pass
        if schema:
            if self.engine == "postgres":
                self._server_run(f"SET search_path TO {q(schema)}")
            elif self.engine == "mysql":
                self._server_run(f"USE {q(schema)}")
            else:
                self._server_run(f"ALTER SESSION SET CURRENT_SCHEMA = {str(schema).upper()}")

    def _server_run(self, sql: str, params=()):
        cur = self.con.cursor()
        cur.execute(_placeholders(sql, self.engine), [_py(v) for v in params])
        return cur

    def rel(self, name: str, alias: str | None = None) -> str:
        """A table or view to read FROM: its name, or (servers) its SQL as a subquery with an alias."""
        if name in self._virtual:
            return f"({self._virtual[name]}) {q(alias or name)}"
        return q(name) + (f" {alias}" if alias else "")

    def _view(self, name: str, sql: str, types: dict | None = None):
        """CREATE VIEW, or (servers, where a session may not make views) keep its SQL to use as a subquery."""
        if self.server:
            self._virtual[name] = sql
            if types is not None:
                self._vtypes[name] = types
            return
        self._drop_view(name)
        self.execute(f"CREATE VIEW {q(name)} AS {sql}")

    def execute(self, sql: str, params=()):
        """Run a statement. With DuckDB every result is read to the end: a half-read result blocks the
        connection for the next statement (newer DuckDB versions refuse to continue)."""
        with self.lock:
            if self.server:
                cur = self._server_run(sql, params)
                return cur
            cur = self.con.execute(sql, list(params))
            if self.d is DuckDB:
                cur.fetchall()
                return None
            return cur

    def df(self, sql: str, params=()) -> pd.DataFrame:
        with self.lock:
            if self.server:
                cur = self._server_run(sql, params)
                rows = cur.fetchall()
                cols = [str(c[0]).lower() if self.engine == "oracle" else str(c[0]) for c in cur.description]
                return pd.DataFrame([tuple(r) for r in rows], columns=cols)
            cur = self.con.execute(sql, list(params))
            if self.d is DuckDB:
                return cur.df()
            return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])

    def scalar(self, sql: str, params=()):
        with self.lock:
            if self.server:
                rows = self._server_run(sql, params).fetchall()
                return rows[0][0] if rows else None
            rows = self.con.execute(sql, list(params)).fetchall()      # read to the end (see execute)
            return rows[0][0] if rows else None

    def _columns(self, rel: str) -> dict[str, str]:
        if self.server:
            return dict(self._vtypes[rel])
        if self.d is DuckDB:
            d = self.df(f"DESCRIBE SELECT * FROM {q(rel)}")
            return dict(zip(d["column_name"], d["column_type"]))
        cur = self.execute(f"SELECT * FROM {q(rel)} LIMIT 0")
        cur.fetchall()
        return {c[0]: "VARCHAR" for c in cur.description}

    def _drop_view(self, name: str):
        if self.server:
            self._virtual.pop(name, None)
            return
        self.execute(f"DROP VIEW IF EXISTS {q(name)}")

    def temp(self, df: pd.DataFrame) -> str:
        """A temporary table holding a small frame (node lists, bridges). Returns its name."""
        name = f"tmp__{next(self._seq)}"
        df = df.astype(str)
        if self.server:
            return self._server_temp(df)
        with self.lock:
            if self.d is DuckDB:
                self.con.register(name + "_df", df)
                self.con.execute(f"CREATE TEMP TABLE {q(name)} AS SELECT * FROM {q(name + '_df')}").fetchall()
                self.con.unregister(name + "_df")
            else:
                cols = ", ".join(f"{q(c)} TEXT" for c in df.columns)
                self.con.execute(f"CREATE TEMP TABLE {q(name)} ({cols})")
                self.con.executemany(f"INSERT INTO {q(name)} VALUES ({', '.join('?' * len(df.columns))})",
                                     df.itertuples(index=False, name=None))
                if "node" in df.columns:
                    self.con.execute(f"CREATE INDEX {q(name + '_i')} ON {q(name)} (node)")
        return name

    def _server_temp(self, df: pd.DataFrame) -> str:
        """A session-only table: TEMP (postgres), TEMPORARY (mysql), a private temporary table (oracle 18c+)."""
        n = next(self._seq)
        with self.lock:
            if self.engine == "oracle":
                name = f"ORA$PTT_DS{n}"
                cols = ", ".join(f"{q(c)} VARCHAR2(4000)" for c in df.columns)
                self._server_run(f"CREATE PRIVATE TEMPORARY TABLE {q(name)} ({cols}) ON COMMIT PRESERVE DEFINITION")
            else:
                name = f"tmp__{n}"
                kind = "TEMP" if self.engine == "postgres" else "TEMPORARY"
                cols = ", ".join(f"{q(c)} VARCHAR(4000)" if self.engine == "mysql" else f"{q(c)} TEXT"
                                 for c in df.columns)
                self._server_run(f"CREATE {kind} TABLE {q(name)} ({cols})")
            rows = [list(r) for r in df.itertuples(index=False, name=None)]
            k = len(df.columns)
            if rows and self.engine in ("postgres", "mysql"):
                per = max(1, 20000 // max(1, k))
                for i in range(0, len(rows), per):
                    chunk = rows[i:i + per]
                    vals = ", ".join(["(" + ", ".join(["?"] * k) + ")"] * len(chunk))
                    self._server_run(f"INSERT INTO {q(name)} VALUES {vals}", [v for r in chunk for v in r])
            elif rows:
                cur = self.con.cursor()
                cur.executemany(_placeholders(f"INSERT INTO {q(name)} VALUES ({', '.join('?' * k)})", "oracle"),
                                rows)
        return name

    def _server_temp_as(self, select: str) -> str:
        """A session-only table holding a query's rows (the joined rows of a fact, read many times)."""
        n = next(self._seq)
        with self.lock:
            if self.engine == "oracle":
                name = f"ORA$PTT_DSW{n}"
                self._server_run(f"CREATE PRIVATE TEMPORARY TABLE {q(name)} ON COMMIT PRESERVE DEFINITION AS {select}")
            elif self.engine == "postgres":
                name = f"w__{n}"
                self._server_run(f"CREATE TEMP TABLE {q(name)} AS {select}")
                self._server_run(f"ANALYZE {q(name)}")
            else:
                name = f"w__{n}"
                self._server_run(f"CREATE TEMPORARY TABLE {q(name)} AS {select}")
        return name

    def drop(self, name: str):
        if self.server:
            with self.lock:
                try:
                    if self.engine == "mysql":
                        self._server_run(f"DROP TEMPORARY TABLE IF EXISTS {q(name)}")
                    elif self.engine == "postgres":
                        self._server_run(f"DROP TABLE IF EXISTS {q(name)}")
                    else:
                        self._server_run(f"DROP TABLE {q(name)}")
                except Exception:                                # noqa: BLE001 - it ends with the session anyway
                    pass
            return
        self.execute(f"DROP TABLE IF EXISTS {q(name)}")

    def close(self):
        if self.con is not None:
            with self.lock:
                try:
                    self.con.close()
                finally:
                    self.con = None

    # ------------------------------------------------------------------ load
    def _config_names(self, t: str) -> dict:
        """{lower-case name: the configuration's spelling} of the columns the configuration uses on table t
        ("t.Column" anywhere, and the table's own key / date / tree columns), so a database that keeps names in
        another case (Oracle's UPPER CASE, a published table's lower case) still matches."""
        seen: dict = {}

        def add(name):
            if isinstance(name, str) and name:
                seen.setdefault(name.lower(), name)

        def walk(x):
            if isinstance(x, dict):
                for k, v in x.items():
                    walk(k)
                    walk(v)
            elif isinstance(x, (list, tuple, set)):
                for v in x:
                    walk(v)
            elif isinstance(x, str) and x.startswith(t + "."):
                add(x[len(t) + 1:])
        c = self.cfg
        walk([c.source, c.metrics, c.dimensions, c.entity_types, c.insights])
        spec = c.tables.get(t) or {}
        for k in ("key", "date"):
            v = spec.get(k)
            for x in (v if isinstance(v, list) else [v]):
                add(x)
        for e in c.entity_types.values():
            if e.get("table") == t:
                for k in ("parent", "name", "label", "key", "id"):
                    add(e.get(k))
        return seen

    def _register_server(self, t: str):
        """raw__t is the published gold table (source.yaml `file:` names it); its columns and types come from
        the database's catalogue. Table and column names are matched whatever their case, and each column is
        read under the configuration's spelling of it."""
        table = server_table(self.cfg, t)
        schema = self.settings.get("schema")
        if self.engine == "oracle":
            owner = f"'{str(schema).upper()}'" if schema else "USER"
            found = self.df(f"SELECT table_name AS name FROM all_tables WHERE owner = {owner} "
                            f"AND lower(table_name) = lower(?)", [table])
            found.columns = [str(c).lower() for c in found.columns]
            table = next((n for n in found["name"] if n == table), found["name"].iloc[0] if len(found) else table)
            meta = self.df(f"SELECT column_name AS name, data_type AS dt, data_scale AS sc FROM all_tab_columns "
                           f"WHERE owner = {owner} AND table_name = ? ORDER BY column_id", [table])
            meta.columns = [str(c).lower() for c in meta.columns]
            real = {r.name: canon_type("oracle", r.dt, scale=r.sc) for r in meta.itertuples()}
        else:
            where = "table_schema = current_schema()" if self.engine == "postgres" else "table_schema = DATABASE()"
            found = self.df(f"SELECT table_name AS name FROM information_schema.tables WHERE {where} "
                            f"AND lower(table_name) = lower(?)", [table])
            found.columns = [str(c).lower() for c in found.columns]
            table = next((n for n in found["name"] if n == table), found["name"].iloc[0] if len(found) else table)
            meta = self.df("SELECT column_name AS name, data_type AS dt, "
                           + ("column_type" if self.engine == "mysql" else "''") + " AS ct "
                           f"FROM information_schema.columns WHERE {where} AND table_name = ? "
                           "ORDER BY ordinal_position", [table])
            meta.columns = [str(c).lower() for c in meta.columns]
            real = {r.name: canon_type(self.engine, r.dt, r.ct) for r in meta.itertuples()}
        if not real:
            raise ConfigError(f"table '{t}': '{table}' is not in the database"
                              + (f" schema {schema}" if schema else "")
                              + " (publish gold there: schema.yaml gold: publish in the Pipeline)")
        names = self._config_names(t)
        as_named = {c: names.get(str(c).lower(), c) for c in real}
        types = {as_named[c]: v for c, v in real.items()}
        if all(a == c for c, a in as_named.items()):
            self._view(f"raw__{t}", f"SELECT * FROM {q(table)}", types)
        else:
            cols = ", ".join(q(c) if a == c else f"{q(c)} AS {q(a)}" for c, a in as_named.items())
            self._view(f"raw__{t}", f"SELECT {cols} FROM {q(table)}", types)

    def _published(self) -> dict:
        """{table: (rows, published_at)} from the Pipeline's _datasense_published, when it is there."""
        try:
            r = self.df(f"SELECT table_name, {q('rows')}, published_at FROM {q('_datasense_published')}")
        except Exception:                                        # noqa: BLE001 - not published by the Pipeline
            return {}
        r.columns = [str(c).lower() for c in r.columns]
        return {str(a): (b, str(c)) for a, b, c in zip(r.table_name, r["rows"], r.published_at)}

    def _register(self, t: str, path: Path):
        from .io import is_delta
        raw = f"raw__{t}"
        if self.server:
            return self._register_server(t)
        if self.d is DuckDB:
            p = lit(str(path))
            if is_delta(path):
                try:
                    self.execute("LOAD delta")
                except Exception:                              # noqa: BLE001 - first use downloads it
                    self.execute("INSTALL delta")
                    self.execute("LOAD delta")
                src = f"delta_scan({p})"
            elif path.suffix.lower() == ".parquet":
                src = f"read_parquet({p})"
            else:
                src = f"read_csv({p}, all_varchar = true, header = true)"
            self.execute(f"CREATE OR REPLACE VIEW {q(raw)} AS SELECT * FROM {src}")
            return
        # sqlite: copy the file in once (as text, like pandas reads CSV); kept while the file is unchanged
        from .io import read_table, stamp
        st = str(stamp(path))
        self.execute("CREATE TABLE IF NOT EXISTS __loaded (name TEXT PRIMARY KEY, path TEXT, stamp TEXT)")
        rows = self.execute("SELECT path, stamp FROM __loaded WHERE name = ?", [raw]).fetchall()
        row = rows[0] if rows else None
        if row == (str(path), st):
            return
        self.execute(f"DROP TABLE IF EXISTS {q(raw)}")
        chunks = (pd.read_csv(path, dtype=str, keep_default_na=True, chunksize=200_000)
                  if path.suffix.lower() in (".csv", ".gz") else [read_table(path).astype("string")])
        with self.lock:
            for i, chunk in enumerate(chunks):
                chunk.to_sql(raw, self.con, if_exists="replace" if i == 0 else "append", index=False)
            date_col = self.cfg.tables[t].get("date")
            if date_col:
                self.con.execute(f"CREATE INDEX {q(raw + '_d')} ON {q(raw)} ({q(date_col)})")
            self.con.execute("INSERT OR REPLACE INTO __loaded VALUES (?, ?, ?)", [raw, str(path), st])
            self.con.commit()

    def load(self) -> "SqlSource":
        if self.con is None:
            self._connect()
        d = self.d
        published = self._published() if self.server else {}
        for t, spec in self.cfg.tables.items():
            p = None if self.server else self.cfg.table_path(t)
            self._register(t, p)
            raw = f"raw__{t}"
            cols = self._columns(raw)
            n = int(self.scalar(f"SELECT COUNT(*) FROM {self.rel(raw)}"))
            if "key" in spec:
                k = q(spec["key"])
                distinct = int(self.scalar(f"SELECT COUNT(*) FROM (SELECT DISTINCT {k} FROM {self.rel(raw)}) x"))
                if n - distinct:
                    raise ConfigError(f"table '{t}': key '{spec['key']}' has {n - distinct} duplicate values")
            sel = []
            for c in cols:
                e = q(c)
                if c == spec.get("date"):
                    e = d.to_date(e)
                    if spec.get("date_grain") == "month":
                        e = d.month_start(e)
                    bad = int(self.scalar(f"SELECT COUNT(*) FROM {self.rel(raw)} WHERE {e} IS NULL"))
                    if bad:
                        raise ConfigError(f"table '{t}': {bad} rows have an empty or unreadable {spec['date']}")
                sel.append(f"{e} AS {q(c.strip())}")
            btypes = None
            if self.server:
                btypes = {c.strip(): ("DATE" if c == spec.get("date") else typ) for c, typ in cols.items()}
            self._view(f"base__{t}", f"SELECT {', '.join(sel)} FROM {self.rel(raw)}", btypes)
            self.rows[t] = n
            if self.server:
                tbl = str(spec.get("file", t)).lower()
                self.fingerprint[t] = {"file": f"{self.settings['connection']}:{tbl}", "rows": n, "bytes": 0,
                                       "modified": (published.get(tbl) or (None, ""))[1]}
            else:
                st = p.stat()
                self.fingerprint[t] = {"file": p.name, "rows": n, "bytes": st.st_size,
                                       "modified": pd.Timestamp(st.st_mtime, unit="s").isoformat(timespec="seconds")}
        self._finish({})                                       # usable before add_derived (latest_date)
        return self

    def _finish(self, derived_by_table: dict):
        """The final view of each table: base columns plus its derived columns, in order."""
        for t in self.cfg.tables:
            cur = f"SELECT * FROM {self.rel('base__' + t)}"
            btypes = self._columns(f"base__{t}")
            cols = list(btypes)
            for name, expr in derived_by_table.get(t, []):
                keep = [q(c) for c in cols if c != name]
                cur = f"SELECT {', '.join(keep + [f'{expr} AS {q(name)}'])} FROM ({cur}) s"
                cols = [c for c in cols if c != name] + [name]
            vtypes = {c: btypes.get(c, "VARCHAR") for c in cols} if self.server else None
            self._view(f"v__{t}", cur, vtypes)
            self.types[t] = self._columns(f"v__{t}")
        self._wide = {}

    def empty_facts(self) -> list:
        return [t for t, spec in self.cfg.tables.items() if "date" in spec and self.rows.get(t) == 0]

    def _date_of(self, v) -> date:
        return pd.Timestamp(v).date()

    def latest_date(self) -> date:
        """DS-DATES (2026-12-31): the latest date of the main fact on or before today; the latest of all when every
        row is in the future (see Source.latest_date)."""
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        col, rel = q(self.cfg.tables[f]["date"]), self.rel("v__" + f)
        upto = self.scalar(f"SELECT MAX({col}) FROM {rel} WHERE {col} <= {self.d.date(date.today())}")
        if upto is None or pd.isna(upto):
            upto = self.scalar(f"SELECT MAX({col}) FROM {rel}")
        return self._date_of(upto)

    def rows_after_today(self) -> int:
        """DS-DATES: rows of the main fact dated after today."""
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        col = q(self.cfg.tables[f]["date"])
        n = self.scalar(f"SELECT COUNT(*) FROM {self.rel('v__' + f)} WHERE {col} > {self.d.date(date.today())}")
        return int(n or 0)

    def first_date(self) -> date:
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        return self._date_of(self.scalar(f"SELECT MIN({q(self.cfg.tables[f]['date'])}) FROM {self.rel('v__' + f)}"))

    # ------------------------------------------------------------------ derived columns
    def add_derived(self, as_of: date) -> "SqlSource":
        d = self.d
        by_table: dict[str, list] = {}
        for name, spec in (self.cfg.source.get("derived") or {}).items():
            t = spec["table"]
            typ = dict(self._columns(f"base__{t}"), **{n: "VARCHAR" for n, _ in by_table.get(t, [])})
            prior = dict(by_table.get(t, []))
            src = prior.get(spec["from"]) or q(spec["from"])
            src_t = d.text(src, typ.get(spec["from"], "VARCHAR"))
            if "map" in spec:
                whens = " ".join(f"WHEN {lit(str(k))} THEN {lit(str(v))}" for k, v in spec["map"].items())
                expr = f"(CASE TRIM({src_t}) {whens} ELSE {lit(spec.get('default'))} END)"
            elif "bins" in spec:
                expr = _cut(d.num(src), spec["bins"], spec["labels"])
            elif "age_bands" in spec:
                age = f"({d.days_to(d.to_date(src), as_of)} / 365.25)"
                expr = _cut(age, spec["age_bands"], spec["labels"])
            else:
                continue
            by_table.setdefault(t, []).append((name, expr))
        self._finish(by_table)
        self.as_of = as_of
        return self

    # ------------------------------------------------------------------ small tables
    def text_expr(self, table: str, col: str, alias: str | None = None) -> str:
        e = f"{alias}.{q(col)}" if alias else q(col)
        return self.d.text(e, self.types[table].get(col, "VARCHAR"))

    def frame(self, table: str, cols: list[str]) -> pd.DataFrame:
        cols = [c for c in cols if c in self.types[table]]
        return self.df(f"SELECT {', '.join(q(c) for c in cols)} FROM {self.rel('v__' + table)}")

    def distinct(self, table: str, cols: list[str]) -> pd.DataFrame:
        texts = [f"{self.text_expr(table, c)} AS {q(c)}" for c in cols]
        where = " AND ".join(f"{q(c)} IS NOT NULL" for c in cols)
        return self.df(f"SELECT DISTINCT {', '.join(texts)} FROM {self.rel('v__' + table)} WHERE {where}")

    def values(self, table: str, col: str) -> list[str]:
        if table not in self.types or col not in self.types[table]:
            return []
        d = self.df(f"SELECT DISTINCT {self.text_expr(table, col)} AS v FROM {self.rel('v__' + table)} "
                    f"WHERE {q(col)} IS NOT NULL")
        return sorted(str(v) for v in d["v"])

    def tree(self, et: dict) -> pd.DataFrame:
        t = et["table"]
        key = self.cfg.tables[t]["key"]
        cols = [key, et["parent"]] + [et[k] for k in ("name", "label") if et.get(k)]
        df = self.frame(t, list(dict.fromkeys(cols)))
        df[key] = df[key].astype(str)
        return build_tree(df, et, key)

    def bridge_table(self, et_name: str, nodes: pd.DataFrame) -> str:
        """A temporary (node, entity_id, child) table for one tree entity type, made once."""
        if et_name not in self._bridges:
            et = self.cfg.entity_types[et_name]
            self._bridges[et_name] = self.temp(bridge(nodes, et.get("scope", "team"), OWN))
        return self._bridges[et_name]

    # ------------------------------------------------------------------ wide (joined) rows, in SQL
    def wide_sql(self, fact: str, needed: set[str]) -> tuple[str, dict]:
        """FROM clause joining the fact to its dimensions, and {table.column: (expression, type)}."""
        order, parent_of, keep = join_plan(self.cfg, fact, needed)
        alias = {fact: "f"}
        joins = []
        for i, t in enumerate(order):
            alias[t] = f"j{i}"
            child, col = parent_of[t]
            key = self.cfg.tables[t]["key"]
            joins.append(f"LEFT JOIN {self.rel('v__' + t, alias[t])} ON {alias[child]}.{q(col)} = {alias[t]}.{q(key)}")
        cols = {}
        for ref in sorted(keep):
            t, c = split_ref(ref)
            if t in alias and c in self.types[t]:
                cols[ref] = (f"{alias[t]}.{q(c)}", self.types[t][c])
        return f"FROM {self.rel('v__' + fact, 'f')} " + " ".join(joins), cols

    def wide(self, fact: str, needed: set[str]) -> pd.DataFrame:
        """The joined rows as a DataFrame. Only for small tables (a tree's people); facts stay in SQL."""
        frm, cols = self.wide_sql(fact, needed)
        return self.df(f"SELECT {', '.join(f'{e} AS {q(r)}' for r, (e, _) in cols.items())} {frm}")

    def materialize(self, fact: str, needed: set[str]) -> tuple[str, dict]:
        """The joined rows as a temporary table (DuckDB keeps it compressed and spills it under its limit)."""
        k = (fact, frozenset(needed))
        if k not in self._wide:
            frm, cols = self.wide_sql(fact, needed)
            name = f"w__{next(self._seq)}"
            sel = ", ".join(f"{e} AS {q(r)}" for r, (e, _) in cols.items())
            if self.server:                                   # joined once into a session-only table
                name = self._server_temp_as(f"SELECT {sel} {frm}")
                self._wide[k] = (name, {r: (q(r), typ) for r, (_, typ) in cols.items()})
                return self._wide[k]
            self.execute(f"CREATE TEMP TABLE {q(name)} AS SELECT {sel} {frm}")
            date_ref = f"{fact}.{self.cfg.tables[fact]['date']}"
            if self.d is SQLite and date_ref in cols:
                self.execute(f"CREATE INDEX {q(name + '_d')} ON {q(name)} ({q(date_ref)})")
            self._wide[k] = (name, {r: (q(r), typ) for r, (_, typ) in cols.items()})
        return self._wide[k]


# ---------------------------------------------------------------------------------------------- aggregation
def metric_sql(d, cfg: Config, fact: str, cols: dict, cond: str, primary: bool) -> list[tuple[str, str, str]]:
    """[(alias, SQL aggregate, kind)] for every base metric of `fact`, counting only rows where `cond`.

    kind is 'sum' (a float) or 'distinct' (a whole number), as in Measurer._metric_columns."""
    out = []

    def col(ref: str) -> tuple[str, str]:
        if ref not in cols:
            raise ConfigError(f"column '{ref}' is not in the data")
        return cols[ref]

    for name, m in cfg.base_metrics().items():
        if m["fact"] != fact:
            continue
        masks = []
        for ref, val in (m.get("where") or {}).items():
            vals = [str(v) for v in (val if isinstance(val, list) else [val])]
            e, typ = col(ref)
            masks.append(f"{d.text(e, typ)} IN ({', '.join(lit(v) for v in vals)})")
        c = " AND ".join([f"({cond})"] + masks)
        if m["agg"] == "count":
            out.append((name, f"SUM(CASE WHEN {c} THEN 1.0 ELSE 0.0 END)", "sum"))
        elif m["agg"] == "count_nonnull":
            e, _ = col(m["column"])
            out.append((name, f"SUM(CASE WHEN {c} AND {d.num(e)} IS NOT NULL THEN 1.0 ELSE 0.0 END)", "sum"))
        elif m["agg"] == "sum":
            e, _ = col(m["column"])
            out.append((name, f"SUM(CASE WHEN {c} THEN COALESCE({d.num(e)}, 0.0) ELSE 0.0 END)", "sum"))
        else:                                                                # count_distinct
            e, _ = col(m["column"])
            out.append((name, f"COUNT(DISTINCT CASE WHEN {c} THEN {e} END)", "distinct"))
    if primary:
        out.append((ROWS, f"SUM(CASE WHEN {cond} THEN 1.0 ELSE 0.0 END)", "sum"))
    return out


def _py(v):
    """A parameter as plain Python (database drivers do not take numpy values)."""
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    return v


def _typed(df: pd.DataFrame, kinds: dict) -> pd.DataFrame:
    for c, k in kinds.items():
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)
            df[c] = df[c].astype("int64") if k == "distinct" else df[c].astype(float)
    return df


class SqlMeasurer(Measurer):
    """Measurer.run with the grouping done in SQL: one query per fact, entity type and breakdown, covering
    every period and window at once. Produces the same Measures as the in-memory Measurer."""

    def run(self) -> Measures:
        cfg, src, d = self.cfg, self.src, self.src.d
        out = Measures(as_of=self.as_of)
        trees = {name: src.tree(et) for name, et in cfg.entity_types.items() if et["kind"] == "tree"}
        for dim, dd in cfg.dimensions.items():
            if dd.get("kind") == "children":
                nodes = trees[dd["of"]]
                out.member_names[dim] = {**dict(zip(nodes.entity_id, nodes.entity_name)), OWN: OWN}

        for fact in cfg.facts:
            if not any(m["fact"] == fact for m in cfg.base_metrics().values()):
                continue
            spec = cfg.tables[fact]
            wide, cols = src.materialize(fact, self._needed(fact))
            reach = cfg.reachable(fact)
            dcol = q(f"{fact}.{spec['date']}")
            wins = []
            for period in cfg.periods:
                for wname, win in zip(WINDOWS, windows(period, self.as_of, cfg.fiscal_start())):
                    lo, hi = win.months() if spec.get("date_grain") == "month" else (win.start, win.end)
                    wins.append((period, wname, lo, hi))
            sel, kinds = [], {}
            for i, (_, _, lo, hi) in enumerate(wins):
                cond = f"{dcol} >= {d.date(lo)} AND {dcol} <= {d.date(hi)}"
                sel.append(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS {q(f'__n{i}')}")
                for name, agg, kind in metric_sql(d, cfg, fact, cols, cond, fact == self.primary):
                    sel.append(f"{agg} AS {q(f'{name}__w{i}')}")
                    kinds[name] = kind
            span = (f"{dcol} >= {d.date(min(w[2] for w in wins))} AND {dcol} <= {d.date(max(w[3] for w in wins))}")

            for et_name, et in cfg.entity_types.items():
                frm, ent, extra = f"FROM {src.rel(wide, 'w')}", None, []
                if et["kind"] == "all":
                    ent = lit("ALL")
                elif et["kind"] == "attribute":
                    ecols = [cfg.ref_for(r, reach) for r in et["columns"]]
                    if not {split_ref(r)[0] for r in ecols} <= set(reach) or any(r not in cols for r in ecols):
                        continue
                    ent = " || ' | ' || ".join(d.text(*cols[r]) for r in ecols)
                    extra.append(f"({ent}) IS NOT NULL")
                else:
                    if et["table"] not in reach:
                        continue
                    node = cols[f"{et['table']}.{cfg.tables[et['table']]['key']}"]
                    b = src.bridge_table(et_name, trees[et_name])
                    frm += f" JOIN {q(b)} b ON {d.text(*node)} = b.node"
                    ent = "b.entity_id"
                members = {TOTAL: None}
                for dim in et.get("dimensions", []):
                    dd = cfg.dimensions[dim]
                    if dd.get("kind") == "children":
                        members[dim] = "b.child"
                    elif split_ref(cfg.ref_for(dd["column"], reach))[0] in reach:
                        ref = cfg.ref_for(dd["column"], reach)
                        if ref not in cols:
                            if ref != dd["column"]:              # a per-fact column this data lacks: skip
                                continue
                            raise ConfigError(f"column '{ref}' is not in the data")
                        members[dim] = f"COALESCE({d.text(*cols[ref])}, '(blank)')"
                for dim, member in members.items():
                    keys = [f"{ent} AS entity_id"] + ([f"{member} AS member"] if member else [])
                    where = " AND ".join([span] + extra)
                    res = src.df(f"SELECT {', '.join(keys + sel)} {frm} WHERE {where}{group_by(d, keys)}")
                    idx = ["entity_id"] + (["member"] if member else [])
                    for i, (period, wname, _, _) in enumerate(wins):
                        part = res[pd.to_numeric(res[f"__n{i}"]) > 0]
                        f = part[idx + [f"{n}__w{i}" for n in kinds]].copy()
                        f.columns = idx + list(kinds)
                        for c in idx:
                            f[c] = f[c].astype(str)
                        f = _typed(f.set_index(idx), kinds).sort_index()
                        k = (period, wname, et_name, dim)
                        prev = out.base.get(k)
                        out.base[k] = f if prev is None else prev.join(f, how="outer").fillna(0.0)

        self._apply_min_rows(out)
        out.entities = self._entity_info(out, trees)
        return out


def measurer_for(cfg: Config, src, as_of: date) -> Measurer:
    return SqlMeasurer(cfg, src, as_of) if isinstance(src, SqlSource) else Measurer(cfg, src, as_of)

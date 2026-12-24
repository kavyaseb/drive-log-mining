"""A sandbox for SQL written by a language model.

Model-written SQL is untrusted input. Three layers, so no single check has to be perfect:

1. **Isolation.** Queries never touch the catalog file. The four tables the agent may
   see (events, vehicle_state_10hz, routes, signal_stats) are copied into a fresh
   in-memory DuckDB. Then external access is switched off (no files, no network, no
   ATTACH) and the configuration is locked, so a query can't switch it back on.
2. **Static checks.** DuckDB's own parser must find exactly one statement, and it must
   be a SELECT. The parsed tree must reference only the allowed tables and no table
   functions (read_csv, glob, ...) or blocked scalar functions (getenv, ...).
3. **Limits.** The query is wrapped in an outer LIMIT and interrupted after a timeout.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

ALLOWED_TABLES = ("events", "vehicle_state_10hz", "routes", "signal_stats")
MAX_ROWS = 200
TIMEOUT_S = 10.0
# Scalar functions that could leak the environment or reach outside the sandbox.
# External access is off anyway; this list fails fast with a clear message.
BLOCKED_FUNCTIONS = {"getenv", "current_setting", "query", "query_table", "sniff_csv", "glob",
                     "read_text", "read_blob", "duckdb_settings", "duckdb_secrets", "load_extension"}
BLOCKED_PREFIXES = ("read_", "parquet_", "duckdb_", "pragma_", "sqlite_", "postgres_", "mysql_", "iceberg_", "delta_")


class GuardError(ValueError):
    """The SQL was refused before it ran. The message is safe to show the model."""


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[tuple]
    truncated: bool = False
    ms: float = 0.0


@dataclass
class Sandbox:
    con: duckdb.DuckDBPyConnection
    tables: dict = field(default_factory=dict)  # name -> row count

    @classmethod
    def from_catalog(cls, catalog: Path) -> "Sandbox":
        """Copy the allowed tables out of the catalog into a locked in-memory database."""
        src = duckdb.connect(str(catalog), read_only=True)
        mem = duckdb.connect(":memory:")
        tables = {}
        try:
            for name in ALLOWED_TABLES:
                try:
                    arrow = src.execute(f"SELECT * FROM {name}").fetch_arrow_table()
                except duckdb.Error:
                    continue  # e.g. no events yet
                mem.register("_src", arrow)
                mem.execute(f"CREATE TABLE {name} AS SELECT * FROM _src")
                mem.unregister("_src")
                tables[name] = arrow.num_rows
        finally:
            src.close()
        return cls.lock(mem, tables)

    @classmethod
    def from_tables(cls, tables: dict) -> "Sandbox":
        """For tests: name -> pyarrow.Table."""
        mem = duckdb.connect(":memory:")
        for name, tbl in tables.items():
            mem.register("_src", tbl)
            mem.execute(f"CREATE TABLE {name} AS SELECT * FROM _src")
            mem.unregister("_src")
        return cls.lock(mem, {k: v.num_rows for k, v in tables.items()})

    @classmethod
    def lock(cls, mem: duckdb.DuckDBPyConnection, tables: dict) -> "Sandbox":
        mem.execute("SET enable_external_access = false")
        mem.execute("SET autoload_known_extensions = false")
        mem.execute("SET autoinstall_known_extensions = false")
        mem.execute("SET lock_configuration = true")
        return cls(mem, tables)

    # ---------- static checks ----------

    def check(self, sql: str) -> str:
        """Return the cleaned statement, or raise GuardError saying why it was refused."""
        sql = (sql or "").strip().rstrip(";").strip()
        if not sql:
            raise GuardError("empty query")
        try:
            stmts = duckdb.extract_statements(sql)
        except duckdb.Error as e:
            raise GuardError(f"could not parse: {e}") from None
        if len(stmts) != 1:
            raise GuardError(f"exactly one statement allowed, got {len(stmts)}")
        if stmts[0].type != duckdb.StatementType.SELECT:
            raise GuardError(f"only SELECT is allowed, got {stmts[0].type.name}")
        tree = self._parse_tree(sql)
        bad_tables, bad_funcs = set(), set()
        _walk(tree, bad_tables, bad_funcs, ctes=set())
        if bad_funcs:
            raise GuardError(f"function not allowed: {', '.join(sorted(bad_funcs))}")
        if bad_tables:
            raise GuardError(f"unknown table(s): {', '.join(sorted(bad_tables))}; "
                             f"allowed: {', '.join(ALLOWED_TABLES)}")
        return sql

    def _parse_tree(self, sql: str) -> dict:
        lit = sql.replace("'", "''")
        try:
            out = json.loads(self.con.execute(f"SELECT json_serialize_sql('{lit}')").fetchone()[0])
        except duckdb.Error as e:
            raise GuardError(f"could not parse: {e}") from None
        if out.get("error"):
            raise GuardError(f"could not parse: {out.get('error_message', 'error')}")
        return out

    # ---------- running ----------

    def run(self, sql: str, max_rows: int = MAX_ROWS, timeout_s: float = TIMEOUT_S) -> QueryResult:
        clean = self.check(sql)
        wrapped = f"SELECT * FROM ({clean}) AS q LIMIT {int(max_rows) + 1}"
        timer = threading.Timer(timeout_s, self.con.interrupt)
        t0 = time.perf_counter()
        timer.start()
        try:
            cur = self.con.execute(wrapped)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        except duckdb.InterruptException:
            raise GuardError(f"query took longer than {timeout_s:.0f} s and was stopped") from None
        except duckdb.Error as e:
            raise GuardError(f"{type(e).__name__}: {str(e).splitlines()[0][:300]}") from None
        finally:
            timer.cancel()
        truncated = len(rows) > max_rows
        return QueryResult(cols, rows[:max_rows], truncated, (time.perf_counter() - t0) * 1000)


def _walk(node, bad_tables: set, bad_funcs: set, ctes: set) -> None:
    """Collect disallowed table references and function calls from a json_serialize_sql tree."""
    if isinstance(node, list):
        for x in node:
            _walk(x, bad_tables, bad_funcs, ctes)
        return
    if not isinstance(node, dict):
        return
    # CTE names declared at this level are legal table names below it
    cte_map = node.get("cte_map", {}).get("map") if isinstance(node.get("cte_map"), dict) else None
    if cte_map:
        ctes = ctes | {c.get("key", "").lower() for c in cte_map if isinstance(c, dict)}
    kind = node.get("type")
    if kind == "BASE_TABLE":
        name = (node.get("table_name") or "").lower()
        schema = (node.get("schema_name") or "").lower()
        catalog = (node.get("catalog_name") or "").lower()
        if (schema not in ("", "main") or catalog not in ("", "memory")
                or (name not in ALLOWED_TABLES and name not in ctes)):
            bad_tables.add(".".join(p for p in (catalog, schema, name) if p))
    elif kind == "TABLE_FUNCTION":
        fn = node.get("function", {})
        bad_funcs.add((fn.get("function_name") or "table function") if isinstance(fn, dict) else "table function")
    if node.get("class") == "FUNCTION" or kind == "FUNCTION":
        fname = (node.get("function_name") or "").lower()
        if fname in BLOCKED_FUNCTIONS or fname.startswith(BLOCKED_PREFIXES):
            bad_funcs.add(fname)
    for v in node.values():
        if isinstance(v, (dict, list)):
            _walk(v, bad_tables, bad_funcs, ctes)

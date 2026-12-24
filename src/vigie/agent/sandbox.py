"""One read-only SQL statement, run in a short-lived child process with time, memory and size limits.

The caller never opens DuckDB. Each query opens the file again, so it also sees a new build after dbt renames it into place.
Why a process and not only DuckDB settings: docs/agents-2026-12.md.
"""

import json
import math
import subprocess
import sys
import threading
from decimal import Decimal
from pathlib import Path
from typing import Any

TIMEOUT_S = 30.0  # ADR 0001: a typical agent query above 30 s is a reason to change the engine
MAX_ROWS = 200
MAX_CELL = 2_000  # characters
MAX_BYTES = 64_000  # all rows of one result, as JSON
MAX_ERROR = 500
THREADS = 2
ADDRESS_SPACE = 2 << 30  # DuckDB's memory_limit does not cover every allocation

_one_at_a_time = threading.Lock()  # the memory limits are per query


class QueryError(Exception):
    """The query was refused, failed or hit a limit. The message can quote data from the tables."""


def run_query(db: Path, sql: str, params: list | None = None, timeout_s: float = TIMEOUT_S) -> dict[str, Any]:
    """{columns, rows, truncated} of one SELECT, or QueryError."""
    request = json.dumps({"db": str(db), "sql": sql, "params": params or [], "cpu_s": math.ceil(timeout_s) * THREADS + 1})
    with _one_at_a_time:
        try:
            # empty environment: nothing to leak. input= also keeps the child away from the MCP stream on our stdin.
            p = subprocess.run([sys.executable, "-I", "-m", __name__], input=request, capture_output=True, text=True, env={}, timeout=timeout_s)
        except subprocess.TimeoutExpired:
            raise QueryError(f"stopped after {timeout_s:g} s: filter on a time range and a region, or aggregate") from None
    if p.returncode != 0:
        raise QueryError("the query process died, most likely on its memory or CPU limit")
    result = json.loads(p.stdout)
    if "error" in result:
        raise QueryError(result["error"])
    return result


def connect(db: str):
    """Read-only DuckDB without file, network or extension access. The configuration is locked last."""
    import duckdb

    con = duckdb.connect(db, read_only=True, config={
        "enable_external_access": "false", "allow_persistent_secrets": "false", "allow_community_extensions": "false",
        "autoinstall_known_extensions": "false", "autoload_known_extensions": "false",
        "memory_limit": "512MB", "threads": str(THREADS), "temp_directory": "",
    })
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET lock_configuration = true")
    return con


def _cell(v: Any) -> Any:
    if isinstance(v, Decimal):
        v = float(v)
    if v is None or isinstance(v, (bool, int)) or (isinstance(v, float) and math.isfinite(v)):
        return v
    s = str(v)
    return s if len(s) <= MAX_CELL else s[:MAX_CELL] + "...[cut]"


def _select(req: dict) -> dict[str, Any]:
    import duckdb

    con = connect(req["db"])
    statements = con.extract_statements(req["sql"])  # DuckDB's own parser, not a keyword match
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError("only one SELECT statement is allowed")
    cur = con.execute(statements[0], req["params"])
    columns = [_cell(d[0]) for d in cur.description]
    rows: list[list] = []
    size = len(json.dumps(columns))
    if size > MAX_BYTES:
        raise ValueError("too many columns")
    fetched = cur.fetchmany(MAX_ROWS + 1)
    for raw in fetched[:MAX_ROWS]:
        row = [_cell(v) for v in raw]
        size += len(json.dumps(row))
        if size > MAX_BYTES:
            break
        rows.append(row)
    return {"columns": columns, "rows": rows, "truncated": len(rows) < len(fetched)}


def _child() -> None:
    import resource

    req = json.load(sys.stdin)
    resource.setrlimit(resource.RLIMIT_AS, (ADDRESS_SPACE, ADDRESS_SPACE))
    resource.setrlimit(resource.RLIMIT_CPU, (req["cpu_s"], req["cpu_s"]))  # if the parent dies, nobody else stops the query
    try:
        result = _select(req)
    except Exception as e:  # DuckDB errors, MemoryError and our own refusals all go back to the model
        result = {"error": f"{type(e).__name__}: {e}"[:MAX_ERROR]}
    json.dump(result, sys.stdout)


if __name__ == "__main__":
    _child()

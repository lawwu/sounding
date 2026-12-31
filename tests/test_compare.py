"""Comparisons run for real, offline: DuckDB stands in for BigQuery and executes the generated SQL."""

import asyncio
import importlib.util
import json
import sys
from functools import cache
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import duckdb
import pytest
from google.api_core.exceptions import BadRequest, ServiceUnavailable
from google.cloud import bigquery
from mcp.server.mcpserver.exceptions import ToolError

from sounding import bq, cli, compare
from sounding.errors import SoundingError
from sounding.mcp_server import create_server

SHOP = Path(__file__).parents[1] / "examples" / "synthetic_shop" / "shop.py"
spec = importlib.util.spec_from_file_location("synthetic_shop", SHOP)
assert spec and spec.loader
shop = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = shop
spec.loader.exec_module(shop)

DATA = shop.build()
CASES = shop.cases(DATA)
DUCK_TYPES = {"INT64": "BIGINT", "STRING": "VARCHAR", "NUMERIC": "DECIMAL(18,2)", "FLOAT64": "DOUBLE", "DATETIME": "TIMESTAMP"}


@cache
def warehouse():
    """Loaded once: comparisons only read."""
    con = duckdb.connect()
    for table, columns in shop.COLUMNS.items():
        con.execute(f"CREATE TABLE {table} ({', '.join(f'{n} {DUCK_TYPES[t]}' for n, t in columns.items())})")
        con.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(columns))})", DATA.tables[table])
    return con


class Warehouse:
    """Just enough of bigquery.Client: dry runs report a schema, real runs return rows."""
    project = "billing-project"

    def __init__(self, con=None, size=1000, statement="SELECT", billed="0", stats=None):
        self.con, self.size, self.statement, self.billed = con or warehouse(), size, statement, billed
        self.stats, self.calls, self.fail = stats or {}, [], None

    def close(self):
        pass

    def query(self, sql, *, job_config, location=None, job_id=None, **_):
        self.calls.append((sql, job_config, job_id))
        if self.fail and not job_config.dry_run:
            raise self.fail
        duck = sql.replace("`", '"').replace("AS NUMERIC", "AS DECIMAL(38,4)").replace("AS STRING", "AS VARCHAR").replace("AS FLOAT64", "AS DOUBLE")
        try:
            columns = self.con.execute("DESCRIBE " + duck).fetchall()
            rows = [] if job_config.dry_run else self.con.execute(duck).fetchall()
        except duckdb.Error as error:
            raise BadRequest("POST https://url", errors=[{"message": "Unrecognized name at [1:8]"}]) from error
        names = [c[0] for c in columns]
        stats = {"statementType": self.statement, "totalBytesProcessed": str(self.size), "totalSlotMs": "5",
                 "totalBytesProcessedAccuracy": "PRECISE", "totalBytesBilled": self.billed if job_config.dry_run else "10485760",
                 "referencedTables": [], "schema": {"fields": [field(n, t) for n, t, *_ in columns]}} | self.stats
        job = bigquery.QueryJob.from_api_repr({
            "jobReference": {"projectId": self.project, "location": "US"} | ({} if job_config.dry_run else {"jobId": job_id}),
            "configuration": {"query": {"query": sql}} | ({"dryRun": True} if job_config.dry_run else {}),
            "status": {"state": "DONE"}, "statistics": {"query": stats}}, Mock(project=self.project))
        job.result = Mock(return_value=[dict(zip(names, r)) for r in rows])
        if job_config.dry_run:
            job.result.side_effect = AssertionError("a dry run has no rows to fetch")
        return job

    @property
    def executed(self):
        return [sql for sql, config, _ in self.calls if not config.dry_run]


def field(name, duck):
    base = duck.removesuffix("[]")
    kind = {"BIGINT": "INTEGER", "INTEGER": "INTEGER", "HUGEINT": "INTEGER", "VARCHAR": "STRING", "DOUBLE": "FLOAT",
            "BOOLEAN": "BOOLEAN", "TIMESTAMP": "DATETIME", "DATE": "DATE"}.get(base, "NUMERIC")
    return {"name": name, "type": kind, "mode": "REPEATED" if duck.endswith("[]") else "NULLABLE"}


@pytest.fixture
def connect(monkeypatch):
    def use(**kwargs):
        c = Warehouse(**kwargs)
        monkeypatch.setattr(bq, "client", lambda: c)
        return c
    return use


def run(old: str, new: str, key: str = "id", **kwargs):
    options: dict[str, Any] = {"allow_billed": True} | kwargs
    return bq.compare_queries(old, new, key.split(","), **options)


@pytest.mark.parametrize("name", CASES)
def test_finds_exactly_the_planted_fault(name, connect):
    connect()
    case = CASES[name]
    result = run(case.old, case.new, case.key)
    assert shop.problems(case, result) == []
    if case.verdict == "inconclusive":
        assert "Choose a key" in result["markdown"]
    else:  # a key that only repeats in the new result was a good key
        assert "Choose a key" not in result["markdown"]
    assert "\n\n\n" not in result["markdown"]


def test_planted_faults_are_really_there():
    """Guards the answer key: a fault planted on no order would make its case pass for nothing."""
    assert all((DATA.split_payments, DATA.orphans, DATA.late_evening, DATA.discounted, DATA.no_discount, DATA.cancelled))
    assert len(DATA.tables["orders"]) == shop.ORDERS and shop.build() == DATA
    assert len(DATA.tables["payments"]) == shop.ORDERS + DATA.split_payments


def test_preview_is_free_and_executes_nothing(connect):
    c = connect()
    case = CASES["columns_changed"]
    result = run(case.old, case.new, case.key, allow_billed=False)
    assert result["status"] == "preview" and result["receipt"]["free"] and result["receipt"]["calls"] == 3
    assert c.executed == [] and "counts" not in result
    assert result["schema"]["removed"] == ["status"]
    assert "Nothing ran" in result["markdown"] and "Columns removed: `status`" in result["markdown"]


def test_paid_run_is_one_capped_query_with_a_receipt(connect):
    c = connect()
    result = run("SELECT 1 AS id", "SELECT 1 AS id", max_bytes_billed=20 * 1024**2)
    assert len(c.executed) == 1
    _, config, job_id = c.calls[-1]
    assert config.maximum_bytes_billed == 20 * 1024**2 and config.use_query_cache is False
    assert config.labels == {"sounding_action": "compare_queries"}
    assert result["receipt"]["job_id"] == job_id and result["receipt"]["billed_bytes"] == 10485760
    assert result["receipt"]["free"] is False and result["preview_receipt"]["free"]


@pytest.mark.parametrize("client,reason", [
    ({"size": 10**12}, "exceeds the cap"),
    ({"billed": "1"}, "did not confirm a free dry run"),
    ({"stats": {"externalServiceCosts": [{"externalService": "VERTEX_AI"}]}}, "external service"),
])
def test_blocked_runs_execute_nothing(connect, client, reason):
    c = connect(**client)
    result = run("SELECT 1 AS id", "SELECT 1 AS id")
    assert result["status"] == "blocked" and c.executed == [] and reason in result["markdown"]


@pytest.mark.parametrize("statement", ["DELETE", "SCRIPT", "CREATE_TABLE_AS_SELECT", None])
def test_only_a_select_can_run(connect, statement):
    c = connect(statement=statement)
    with pytest.raises(SoundingError, match="single SELECT"):
        run("SELECT 1 AS id", "SELECT 1 AS id")
    assert c.executed == []


def test_bad_sql_names_the_query_at_fault(connect):
    connect()
    with pytest.raises(SoundingError, match=r"rejected the new query. Unrecognized name at \[1:8\]$"):
        run("SELECT 1 AS id", "SELECT nope FROM missing")


def test_failed_submission_keeps_the_job_id_and_is_not_retried(connect):
    c = connect()
    c.fail = ServiceUnavailable("lost")
    result = run("SELECT 1 AS id", "SELECT 1 AS id")
    assert result["status"] == "failed" and result["verdict"] is None and len(c.calls) == 4
    assert result["receipt"]["submission"] == "unknown" and result["receipt"]["requested_job_id"].startswith("sounding_")


def rows(*values, columns="id, v"):
    return f"SELECT * FROM (VALUES {', '.join(values)}) AS t({columns})"


@pytest.mark.parametrize("old,new,key,changed", [
    (rows("(1, 'a')", "(NULL, 'b')"), rows("(NULL, 'b')", "(1, 'a')"), "id", 0),          # NULL keys pair up
    (rows("(1, 'nan'::DOUBLE)"), rows("(1, 'nan'::DOUBLE)"), "id", 0),
    (rows("(1, 'inf'::DOUBLE)"), rows("(1, '-inf'::DOUBLE)"), "id", 1),
    (rows("(1, 'inf'::DOUBLE)"), rows("(1, 5::DOUBLE)"), "id", 1),
    (rows("(1, NULL::DOUBLE)"), rows("(1, 0::DOUBLE)"), "id", 1),
    (rows("(1, 0::DOUBLE)"), rows("(1, 1e-12::DOUBLE)"), "id", 1),                         # relative, so 0 is exact
    (rows("(1, 2)"), rows("(1, 2::DOUBLE)"), "id", 0),
    (rows("(1, 1, 'a')", "(1, 2, 'b')", columns="id, line, v"), rows("(1, 1, 'a')", "(1, 2, 'c')", columns="id, line, v"), "id,line", 1),
    (rows("(1, 'a')", columns="ID, V"), rows("(1, 'b')"), "Id", 1),                        # names ignore case
    ("SELECT 1 AS id, 'a' AS v; ", "SELECT 1 AS id, 'a' AS v -- note", "id", 0),
])
def test_edge_values(connect, old, new, key, changed):
    connect()
    assert run(old, new, key)["counts"]["keys_changed"] == changed


def test_empty_results_and_key_only_queries(connect):
    connect()
    empty = run("SELECT 1 AS id WHERE FALSE", "SELECT 1 AS id WHERE FALSE")
    assert empty["verdict"] == "same" and empty["counts"]["rows_old"] == 0
    gone = run("SELECT 1 AS id, 5 AS v", "SELECT 1 AS id, 5 AS v WHERE FALSE")
    assert gone["counts"]["keys_lost"] == 1 and "| `v` | 0 | 5 | NULL | – |" in gone["markdown"]


def test_numeric_type_change_is_reported_even_when_values_match(connect):
    connect()
    result = run(rows("(1, 2)"), rows("(1, 2::DOUBLE)"))
    assert result["verdict"] == "different" and result["schema"]["not_compared"] == []
    assert "`v` INT64 → FLOAT64" in result["markdown"]


def test_row_values_never_appear(connect):
    connect()
    result = run(rows("(1, 'secret-old')"), rows("(1, 'secret-new')"))
    result.pop("sql")
    assert result["counts"]["keys_changed"] == 1 and "secret" not in json.dumps(result)
    without = run(rows("(1, 41)"), rows("(1, 42)"), totals=False)
    without.pop("sql")
    assert "42" not in json.dumps(without["columns"]) and "42" not in without["markdown"]


@pytest.mark.parametrize("old,new,key,message", [
    ("SELECT 1 AS id", "SELECT 1 AS other", "id", "new query has no column named id"),
    ("SELECT 1 AS id", "SELECT 'x' AS id", "id", "cannot be a key"),
    ("SELECT 1.5::DOUBLE AS id", "SELECT 1.5::DOUBLE AS id", "id", "cannot be a key"),
    ("SELECT 1 AS id", "SELECT 1 AS id", "id,ID", "different key columns"),
])
def test_unusable_keys_are_refused_before_anything_runs(connect, old, new, key, message):
    c = connect()
    with pytest.raises(SoundingError, match=message):
        run(old, new, key)
    assert c.executed == []


@pytest.mark.parametrize("bad", [{"max_bytes_billed": 1}, {"max_bytes_billed": compare.MAX_BYTES + 1}, {"tolerance": 1},
                                 {"tolerance": float("nan")}, {"allow_billed": 1}, {"totals": "no"}, {"location": "US`"}])
def test_bad_options_fail_before_bigquery(bad):
    with pytest.raises(SoundingError):
        run("SELECT 1 AS id", "SELECT 1 AS id", **bad)


def test_repeated_columns_are_compared_as_text_and_names_are_quoted():
    schema = [bigquery.SchemaField("id", "INTEGER"), bigquery.SchemaField("tags`; x", "STRING", mode="REPEATED")]
    p = compare.plan(schema, schema, ["id"])
    sql = compare.comparison_sql("SELECT 1", "SELECT 1", p, 0.0, True, bq.quote_identifier)
    assert "TO_JSON_STRING(`tags\\`; x`)" in sql and p.columns[0].new_type == "ARRAY<STRING>"


@pytest.mark.parametrize("text,size", [("500MB", 5 * 10**8), ("2 GiB", 2**31), ("1.5gb", 15 * 10**8), ("42", 42)])
def test_byte_sizes(text, size):
    assert compare.byte_size(text) == size


@pytest.mark.parametrize("text", ["", "ten", "5 parsecs", "-1GB"])
def test_bad_byte_sizes(text):
    with pytest.raises(ValueError):
        compare.byte_size(text)


def test_cli_prints_markdown_or_json_and_fails_when_blocked(connect, monkeypatch, tmp_path, capsys):
    connect()
    case = CASES["fanout"]
    paths = [tmp_path / "old.sql", tmp_path / "new.sql"]
    for path, sql in zip(paths, (case.old, case.new)):
        path.write_text(sql)
    command = ["sounding", "compare", *map(str, paths), "--key", "order_id", "--allow-billed"]
    monkeypatch.setattr(sys, "argv", command)
    cli.main()
    assert "A join may be repeating rows" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", [*command, "--json"])
    cli.main()
    assert json.loads(capsys.readouterr().out)["counts"]["keys_multiplied"] == DATA.split_payments
    connect(size=10**12)
    with pytest.raises(SystemExit) as stop:
        cli.main()
    assert stop.value.code == 2


def test_mcp_tool_is_free_unless_authorized(connect):
    c = connect()
    args = {"old_sql": "SELECT 1 AS id, 2 AS v", "new_sql": "SELECT 1 AS id, 3 AS v", "key": ["id"]}

    def payload(result):
        return json.loads(result.content[0].text)

    async def check():
        app = create_server()
        preview = payload(await app.call_tool("compare_query_results", args))
        assert preview["status"] == "preview" and "sql" not in preview and c.executed == []
        for value in (1, "true"):
            with pytest.raises(ToolError):
                await app.call_tool("compare_query_results", args | {"allow_billed": value})
        assert c.executed == []
        paid = payload(await app.call_tool("compare_query_results", args | {"allow_billed": True}))
        assert paid["counts"]["keys_changed"] == 1 and paid["markdown"].startswith("### ⚠️ Results differ")
    asyncio.run(check())

import asyncio
import json
import os
import sys

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult

from sounding import bq, catalog, workload
from sounding.mcp_server import create_server


def test_tool_schemas_and_bounds(monkeypatch):
    async def check():
        app=create_server()
        schemas={t.name:t.input_schema for t in await app.list_tools()}
        assert {"describe_dataset","search_routines","describe_routine","cost_report"} <= set(schemas)
        assert schemas["cost_report"]["properties"]["hours"]["maximum"]==bq.COST_REPORT_MAX_HOURS
        assert schemas["search_routines"]["properties"]["limit"]["maximum"]==100
        n=schemas["preview_rows"]["properties"]["n"]
        assert n["minimum"]==1 and n["maximum"]==50
        assert schemas["search_catalog"]["properties"]["limit"]["maximum"]==100
        assert schemas["estimate_query_cost"]["properties"]["sql"]["maxLength"]==bq.MAX_SQL_LENGTH
        scan = schemas["query_opportunities"]
        assert scan["required"] == ["location"]
        assert scan["properties"]["allow_billed"]["default"] is False
        assert scan["properties"]["max_bytes_billed"]["maximum"] == workload.MAX_BYTES
        assert scan["properties"]["max_bytes_billed"]["default"] == workload.DEFAULT_MAX_BYTES
        assert schemas["inspect_query_job"]["properties"]["include_sql"]["default"] is False
        assert "query_opportunity_report" in schemas
        for n in [-1,0,51]:
            with pytest.raises(ToolError): await app.call_tool("preview_rows",{"table":"p.d.t","n":n})
        with pytest.raises(ToolError,match="latest catalog"):
            await app.call_tool("describe_table",{"table":"p.d.missing"})
        with pytest.raises(ToolError,match="not in the catalog"):
            await app.call_tool("describe_dataset",{"dataset":"p.missing"})
    asyncio.run(check())


def test_monitoring_tools_forward_opt_in_and_read_saved_results(monkeypatch):
    seen = []
    def scan(location, **kwargs):
        seen.append((location, kwargs))
        return {"status": "complete" if kwargs["allow_billed"] else "preview"}
    monkeypatch.setattr(bq, "query_opportunities", scan)
    saved = catalog.save_workload_report({"status": "complete", "project": "saved-project"})
    async def check():
        app = create_server()
        await app.call_tool("query_opportunities", {"location": "US"})
        await app.call_tool("query_opportunities", {"location": "EU", "allow_billed": True, "rank_by": "slot_ms"})
        reports = await app.call_tool("list_query_opportunity_reports", {"project": "saved-project"})
        assert saved["report_id"] in str(reports)
        result = await app.call_tool("query_opportunity_report", {"report_id": saved["report_id"]})
        assert "saved-project" in str(result)
        with pytest.raises(ToolError):
            await app.call_tool("query_opportunities", {"location": "US", "max_bytes_billed": workload.MAX_BYTES + 1})
    asyncio.run(check())
    assert seen[0][0] == "US" and seen[0][1]["allow_billed"] is False
    assert seen[1][0] == "EU" and seen[1][1]["allow_billed"] is True


def test_missing_table_is_protocol_error_over_stdio():
    async def check():
        params=StdioServerParameters(command=sys.executable,args=["-m","sounding.cli","mcp"],
                                     env=dict(os.environ,SOUNDING_CATALOG=str(catalog.CATALOG)))
        async with stdio_client(params) as (read,write):
            async with ClientSession(read,write) as session:
                await session.initialize()
                result=await session.call_tool("describe_table",{"table":"p.d.missing"})
                assert result.is_error
                assert result.content[0].type == "text"
                assert "latest catalog" in result.content[0].text
                result=await session.call_tool("search_catalog",{})
                assert not result.is_error
    asyncio.run(check())


def test_browse_refresh_and_history_tools(monkeypatch, seed):
    from sounding import refresh
    seed()
    started = []
    monkeypatch.setattr(refresh.Manager, 'start', lambda self,datasets,projects,**options: started.append((datasets,projects)) or {'status':'running'})
    async def check():
        app = create_server()
        schemas = {t.name:t.input_schema for t in await app.list_tools()}
        assert schemas['table_query_history']['properties']['days']['default'] == 30
        assert schemas['refresh_metadata']['properties']['projects']['anyOf'][0]['maxItems'] == 25
        assert 'p.d' in str(await app.call_tool('browse_catalog', {}))
        await app.call_tool('refresh_metadata', {'projects':['p','q']})
        assert 'idle' in str(await app.call_tool('refresh_status', {}))
        assert 'p.d.t' in str(await app.call_tool('search_catalog', {'dataset':'p.d'}))
        routines = await app.call_tool("search_routines", {"q": "missing"})
        assert isinstance(routines, CallToolResult) and routines.content[0].type == "text"
        assert json.loads(routines.content[0].text)["coverage"] == {"unknown": 1}
    asyncio.run(check())
    assert started == [(None,['p','q'])]


def test_metadata_tools_omit_rows_and_saved_preview_is_local_and_bounded(monkeypatch, seed):
    from conftest import table_row
    rows = [{"id": "sample-marker"}, {"id": "second-marker"}]
    seed([table_row(preview_rows=rows, preview_status="harvested")])
    with catalog.connect() as con:
        remote = catalog.describe(con, "p.d.t")
    monkeypatch.setattr(bq, "load_table_metadata", lambda table: remote)
    def payload(result):
        assert isinstance(result, CallToolResult) and not result.is_error
        assert result.content[0].type == "text"
        return json.loads(result.content[0].text)
    async def check():
        app = create_server()
        for name in ("describe_table", "load_table_metadata"):
            response = await app.call_tool(name, {"table": "p.d.t"})
            metadata = payload(response)
            assert "sample-marker" not in str(response)
            assert "preview_rows" not in metadata and metadata["preview_row_count"] == 2
        saved = await app.call_tool("saved_preview_rows", {"table": "p.d.t", "n": 1})
        assert payload(saved)["rows"] == rows[:1]
        for invalid in (0, 11, True):
            with pytest.raises(ToolError):
                await app.call_tool("saved_preview_rows", {"table": "p.d.t", "n": invalid})
    asyncio.run(check())
    assert remote["preview_rows"] == rows


def test_paid_and_sql_disclosure_flags_require_json_booleans(monkeypatch):
    from unittest.mock import Mock
    scan = Mock(return_value={"status": "preview"})
    lookup = Mock(return_value={"id": "job"})
    monkeypatch.setattr(bq, "query_opportunities", scan)
    monkeypatch.setattr(bq, "inspect_query_job", lookup)
    async def check():
        app = create_server()
        for tool, args, flag, call in (
            ("query_opportunities", {"location": "EU"}, "allow_billed", scan),
            ("inspect_query_job", {"location": "EU", "job_id": "job"}, "include_sql", lookup),
        ):
            for value in (1, 0, "true", "false", "yes", "1", None):
                with pytest.raises(ToolError):
                    await app.call_tool(tool, args | {flag: value})
            call.assert_not_called()
            for options, expected in (({}, False), ({flag: False}, False), ({flag: True}, True)):
                await app.call_tool(tool, args | options)
                assert call.call_args.kwargs[flag] is expected
    asyncio.run(check())


def test_stdio_sample_disclosure_and_paid_opt_in(seed):
    from conftest import table_row
    seed([table_row(preview_rows=[{"id": "stdio-marker"}], preview_status="harvested")])
    async def check():
        # Keep even a validation regression offline.
        program = ("from sounding import bq, mcp_server; "
                   "bq.query_opportunities = lambda *a, **kw: {'opt_in': kw['allow_billed']}; "
                   "bq.inspect_query_job = lambda *a, **kw: {'opt_in': kw['include_sql']}; "
                   "mcp_server.serve()")
        params = StdioServerParameters(command=sys.executable, args=["-c", program],
                                       env=dict(os.environ, SOUNDING_CATALOG=str(catalog.CATALOG)))
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                table = {"table": "p.d.t"}
                result = await session.call_tool("describe_table", table)
                assert not result.is_error and "stdio-marker" not in str(result)
                saved = await session.call_tool("saved_preview_rows", table)
                assert not saved.is_error and "stdio-marker" in str(saved)
                for tool, args, flag in (
                    ("query_opportunities", {"location": "EU"}, "allow_billed"),
                    ("inspect_query_job", {"location": "EU", "job_id": "job"}, "include_sql"),
                ):
                    for opt_in in (1, "yes", "true"):
                        result = await session.call_tool(tool, args | {flag: opt_in})
                        assert result.is_error
                    for options, expected in (({}, False), ({flag: False}, False), ({flag: True}, True)):
                        result = await session.call_tool(tool, args | options)
                        assert not result.is_error and result.content[0].type == "text"
                        assert json.loads(result.content[0].text)["opt_in"] is expected
    asyncio.run(check())

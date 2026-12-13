import sys
import json

import pytest
from google.auth.exceptions import DefaultCredentialsError, RefreshError

from sounding import bq, cli
from sounding.errors import public_error
from conftest import table_row


def run(monkeypatch, capsys, *args):
    monkeypatch.setattr(sys, "argv", ["sounding", *args])
    try:
        cli.main()
    except SystemExit as exit:
        return exit.code, capsys.readouterr()
    return 0, capsys.readouterr()


@pytest.mark.parametrize("error,text,status", [
    (DefaultCredentialsError("none"), "No Google credentials found", 401),
    (RefreshError("expired"), "expired or were revoked", 401)])
def test_credential_errors_say_how_to_log_in(error, text, status):
    message, code = public_error(error)
    assert text in message and "gcloud auth application-default login" in message and code == status


def test_cli_credential_error(monkeypatch, capsys):
    def no_credentials(*a, **k):
        raise DefaultCredentialsError("Your default credentials were not found.")
    monkeypatch.setattr(bq, "harvest", no_credentials)
    code, _ = run(monkeypatch, capsys, "harvest", "p.d")
    assert "No Google credentials found" in code


def test_cli_names_unexpected_errors(monkeypatch, capsys):
    def broken(*a, **k):
        raise KeyError("tableReference")
    monkeypatch.setattr(bq, "harvest", broken)
    code, _ = run(monkeypatch, capsys, "harvest", "p.d")
    assert code == "sounding: The operation failed: KeyError: 'tableReference'"


def test_show_prints_unknown_sizes_as_unknown(seed, monkeypatch, capsys):
    seed([table_row(), table_row("p.d.v", type="VIEW", num_rows=None, num_bytes=None)], [])
    code, out = run(monkeypatch, capsys, "show")
    view = next(line for line in out.out.splitlines() if line.endswith("p.d.v"))
    assert code == 0 and view.split()[:2] == ["unknown", "unknown"]
    assert "0.00" not in view


@pytest.mark.parametrize("execute", [False, True])
def test_query_opportunities_cli_explicit_billing_and_options(monkeypatch, capsys, execute):
    seen = {}
    def scan(**kwargs):
        seen.update(kwargs)
        return {"status": "complete" if kwargs["allow_billed"] else "preview"}
    monkeypatch.setattr(bq, "query_opportunities", scan)
    args = ["query-opportunities", "--location", "EU", "--project", "p",
            "--scope", "project", "--rank-by", "slot_ms", "--hours", "24"]
    if execute:
        args.append("--allow-billed")
    code, out = run(monkeypatch, capsys, *args)
    assert code == 0 and json.loads(out.out)["status"] == ("complete" if execute else "preview")
    assert seen["allow_billed"] is execute and seen["location"] == "EU"
    assert seen["project"] == "p" and seen["scope"] == "project"
    assert seen["rank_by"] == "slot_ms" and seen["hours"] == 24


@pytest.mark.parametrize("status", ["blocked", "failed"])
def test_unsuccessful_scan_preserves_json_and_exits_nonzero(monkeypatch, capsys, status):
    monkeypatch.setattr(bq, "query_opportunities", lambda **k: {"status": status, "receipt": {"job_id": "j"}})
    code, out = run(monkeypatch, capsys, "query-opportunities", "--location", "US", "--allow-billed")
    assert code == 2 and json.loads(out.out)["receipt"]["job_id"] == "j"


def test_query_report_cli_is_local(monkeypatch, capsys):
    from sounding import catalog
    saved = catalog.save_workload_report({"status": "complete", "project": "p"})
    code, out = run(monkeypatch, capsys, "query-report", saved["report_id"])
    assert code == 0 and json.loads(out.out) == saved


def test_refresh_cli_partial_results_and_table_history(monkeypatch, capsys):
    from google.api_core.exceptions import Forbidden
    monkeypatch.setattr(bq, 'project_datasets', lambda p: {'datasets':[p+'.d'], 'unreachable':[], 'receipt':{}})
    monkeypatch.setattr(bq, 'harvest', lambda *args: (_ for _ in ()).throw(Forbidden('denied')))
    code, output = run(monkeypatch, capsys, 'refresh', '--project', 'p')
    assert code == 2
    assert json.loads(output.out)['datasets'][0]['status'] == 'failed'
    seen = []
    monkeypatch.setattr(bq, 'table_queries', lambda table,days,**kwargs: seen.append((table,days,kwargs)) or {'jobs':[]})
    code, output = run(monkeypatch, capsys, 'table-queries', 'p.d.t', '--scope', 'project')
    assert code == 0 and seen[0][1] == 30 and seen[0][2]['scope'] == 'project'


@pytest.mark.parametrize("command", ["harvest", "refresh"])
@pytest.mark.parametrize("include", [False, True])
def test_preview_rows_flag_is_explicit_and_warns(monkeypatch, capsys, command, include):
    seen = []
    monkeypatch.setattr(bq, "harvest", lambda datasets, progress, **kwargs: seen.append(kwargs) or bq.free_api_receipt("tables.get"))
    args = [command, "p.d"] + (["--include-preview-rows"] if include else [])
    code, output = run(monkeypatch, capsys, *args)
    assert code == 0
    assert seen == ([{"include_preview_rows": True}] if include else [{}])
    assert ("material delay" in output.err) is include


@pytest.mark.parametrize("include", [False, True])
def test_harvest_project_flag_discovers_multiple_projects_and_deduplicates(monkeypatch, capsys, include):
    seen = []
    monkeypatch.setattr(bq, "project_datasets", lambda p: {"datasets":[p + ".d"], "unreachable":[], "receipt":{}})
    monkeypatch.setattr(bq, "harvest", lambda datasets, progress, **kwargs: seen.append((datasets, kwargs)) or bq.free_api_receipt("tables.get"))
    args = ["harvest", "p.d", "--project", "p", "--project", "q"] + (["--include-preview-rows"] if include else [])
    code, output = run(monkeypatch, capsys, *args)
    assert code == 0 and json.loads(output.out)["status"] == "complete"
    assert sorted(ds[0] for ds, _ in seen) == ["p.d", "q.d"]
    assert all(kwargs == ({"include_preview_rows": True} if include else {}) for _, kwargs in seen)
    assert ("material delay" in output.err) is include


def test_harvest_requires_a_dataset_or_project(monkeypatch, capsys):
    code, output = run(monkeypatch, capsys, "harvest")
    assert code == 2 and "dataset or --project" in output.err


def test_import_lists_combine_files_arguments_and_duplicates(tmp_path, monkeypatch, capsys):
    projects = tmp_path / "projects.txt"
    projects.write_text("# projects\np, q\np # duplicate\n")
    datasets = tmp_path / "datasets.json"
    datasets.write_text('["r.sales", "s.events,r.sales"]')
    seen = []
    monkeypatch.setattr(bq, "project_datasets", lambda p: {"datasets":[p + ".d"],"unreachable":[],"receipt":{}})
    monkeypatch.setattr(bq, "harvest", lambda ds, progress: seen.extend(ds) or {})
    code, output = run(monkeypatch, capsys, "harvest", "p.d", "--project", "p,q", "--projects-file", str(projects),
                       "--dataset", "r.sales,t.extra", "--datasets-file", str(datasets))
    assert code == 0
    assert sorted(seen) == ["p.d", "q.d", "r.sales", "s.events", "t.extra"]


def test_bad_import_file_stops_before_network(tmp_path, monkeypatch, capsys):
    path = tmp_path / "bad.json"
    path.write_text('[12]')
    code, output = run(monkeypatch, capsys, "refresh", "--projects-file", str(path))
    assert code == 2 and "array of names" in output.err


def test_inventory_filters_and_resume_cli(monkeypatch, capsys):
    from sounding import refresh
    seen=[]
    monkeypatch.setattr(refresh.Job, 'run', lambda self: seen.append(self) or {'status':'complete'})
    code, output = run(monkeypatch,capsys,'harvest','--project','p','--inventory-only',
                       '--include-dataset','prod*','--exclude-dataset','*_scratch','--include-hidden',
                       '--project-concurrency','2','--resume')
    assert code == 0
    job=seen[0]
    assert job.inventory_only and job.resume and job.project_concurrency == 2
    assert job.filters == {'include_datasets':['prod*'],'exclude_datasets':['*_scratch'],'include_hidden':True}


def test_export_prints_every_matching_table_as_one_line_of_json(seed, monkeypatch, capsys):
    from sounding import catalog
    from conftest import column_row
    monkeypatch.setattr(catalog, "EXPORT_PAGE", 2)  # more than one page, so paging is exercised
    seed([table_row(), table_row("p.d.orders_2", num_rows=None), table_row("p.d.v", type="VIEW", num_rows=None, num_bytes=None)],
         [column_row(), column_row("amount"), column_row("id", "p.d.orders_2")])
    seed([table_row("p.other.t", preview_rows=[{"id": "secret"}], preview_status="ok")], [column_row(fqn="p.other.t")], dataset="p.other")

    code, out = run(monkeypatch, capsys, "export")
    tables = [json.loads(line) for line in out.out.splitlines()]
    assert code == 0 and out.err.strip() == "4 tables"
    assert [t["fqn"] for t in tables] == ["p.d.orders_2", "p.d.t", "p.d.v", "p.other.t"]  # all of them, by name, not a page of 50
    first = next(t for t in tables if t["fqn"] == "p.d.t")
    assert (first["num_rows"], first["num_bytes"], [c["path"] for c in first["columns"]]) == (10, 2**40, ["id", "amount"])
    assert first["harvested_at"].endswith("+00:00") and first["source"] == "catalog (tables.get, free)"
    assert tables[0]["num_rows"] is None  # unknown stays unknown
    assert not any(key.startswith("preview") or key == "recommendations" for t in tables for key in t)  # sample rows are data, and stay home

    code, out = run(monkeypatch, capsys, "export", "orders", "--dataset", "p.d")
    assert code == 0 and [json.loads(line)["fqn"] for line in out.out.splitlines()] == ["p.d.orders_2"]
    code, out = run(monkeypatch, capsys, "export", "--project", "nowhere")
    assert code == 0 and out.out == "" and out.err.strip() == "0 tables"


def test_describe_says_when_the_table_was_harvested(seed, monkeypatch, capsys):
    seed()
    code, out = run(monkeypatch, capsys, "describe", "p.d.t")
    assert code == 0 and json.loads(out.out)["harvested_at"].endswith("+00:00")


def test_direct_harvest_reports_exclusions_and_partial_coverage(monkeypatch, capsys):
    seen = []
    def harvest(datasets, progress, **options):
        seen.append((datasets, options))
        return bq.free_api_receipt("tables.get") | {
            "coverage": {"p.d": {"status": "partial", "warnings": ["Row samples were unavailable."]}}}
    monkeypatch.setattr(bq, "harvest", harvest)
    code, out = run(monkeypatch, capsys, "harvest", "p.d", "p._hidden", "_other", "--include-preview-rows")
    assert code == 0 and seen == [(["p.d"], {"include_preview_rows": True})]
    assert "p._hidden" in out.err and "_other" in out.err
    assert "p.d: Row samples were unavailable." in out.err
    code, out = run(monkeypatch, capsys, "harvest", "p._hidden")
    assert code == 0 and len(seen) == 1 and "--include-hidden" in out.err
    code, out = run(monkeypatch, capsys, "harvest", "p._hidden", "_other", "--include-hidden")
    assert code == 0 and seen[-1] == (["p._hidden", "_other"], {})


def test_scan_rejection_returns_failure_json_and_preview_receipt(monkeypatch, capsys):
    from google.api_core.exceptions import Forbidden
    from test_workload import monitor_client
    c, preview, _ = monitor_client(monkeypatch)
    c.query.side_effect = [preview, Forbidden("private denial")]
    code, out = run(monkeypatch, capsys, "query-opportunities", "--location", "EU", "--allow-billed")
    assert code == 2
    report = json.loads(out.out)
    assert report["status"] == "failed" and report["preview_receipt"]["free"]
    assert "private denial" not in out.out and c.query.call_count == 2


@pytest.mark.parametrize("during", ["submission", "result"])
def test_interrupted_scan_returns_json_and_saves_job_identity(monkeypatch, capsys, during):
    from test_workload import monitor_client
    from sounding import catalog
    c, preview, paid = monitor_client(monkeypatch)
    if during == "submission":
        c.query.side_effect = [preview, KeyboardInterrupt()]
    else:
        paid.result.side_effect = KeyboardInterrupt()
    code, out = run(monkeypatch, capsys, "query-opportunities", "--location", "EU", "--allow-billed")
    assert code == 2 and c.query.call_count == 2
    report = json.loads(out.out)
    assert report["status"] == "failed" and "interrupted" in report["error"]
    receipt = report["receipt"]
    assert receipt["requested_job_id"] == c.query.call_args.kwargs["job_id"]
    if during == "submission":
        assert receipt["submission"] == "unknown" and receipt["job_id"] is None
    else:
        assert receipt["submission"] == "submitted" and receipt["job_id"] == "scan"
        assert receipt["billed_bytes"] == 10 * 1024**2
    with catalog.connect() as con:
        assert catalog.workload_report(con) == report


def test_qualified_include_hidden_remains_tracked_and_resumable(monkeypatch, capsys):
    def harvest(datasets, progress):
        assert datasets == ["p._hidden"]
        return {"coverage": {"p._hidden": {"status": "partial", "warnings": ["Sample unavailable."]}}}
    monkeypatch.setattr(bq, "harvest", harvest)
    args = ("harvest", "p._hidden", "--include-hidden")
    code, out = run(monkeypatch, capsys, *args)
    saved = json.loads(out.out)
    assert code == 2 and saved["status"] == "partial"
    assert saved["datasets"][0]["message"] == "Sample unavailable."
    monkeypatch.setattr(bq, "harvest", lambda *args: {})
    code, out = run(monkeypatch, capsys, *args, "--resume")
    assert code == 0 and json.loads(out.out)["id"] == saved["id"]


def test_export_retains_selected_snapshots_across_refresh(seed, monkeypatch, capsys):
    from contextlib import contextmanager
    from sounding import catalog
    from conftest import column_row
    first = seed([table_row("p.d." + name) for name in "abc"],
                 [column_row("original", "p.d." + name) for name in "abc"])
    monkeypatch.setattr(catalog, "EXPORT_PAGE", 1)
    original = catalog.connect
    reads = 0

    @contextmanager
    def interleave(**kwargs):
        nonlocal reads
        with original(**kwargs) as db:
            yield db
        if not kwargs.get("write"):
            reads += 1
            if reads == 2:
                seed([table_row("p.d." + name) for name in "abz"], [])

    monkeypatch.setattr(catalog, "connect", interleave)
    code, out = run(monkeypatch, capsys, "export")
    tables = [json.loads(line) for line in out.out.splitlines()]
    assert code == 0 and out.err.strip() == f"{len(tables)} tables"
    assert [t["fqn"] for t in tables] == ["p.d.a", "p.d.b", "p.d.c"]
    assert all(t["snapshot_id"] == first and t["columns"][0]["path"] == "original" for t in tables)


def test_show_reports_name_only_scope_even_on_a_miss(seed, monkeypatch, capsys):
    seed([table_row(metadata_level="inventory")], [])
    code, out = run(monkeypatch, capsys, "show", "not-found")
    assert code == 0 and not out.out and "1 table searched by name only" in out.err
    code, out = run(monkeypatch, capsys, "routines", "not-found")
    assert code == 0 and not out.out and "searched by name only" not in out.err
    assert "Routine coverage unknown for 1 dataset" in out.err


def test_saved_query_reports_are_listed_locally(monkeypatch, capsys):
    from sounding import catalog
    saved = catalog.save_workload_report({"project": "p", "location": "EU", "scope": "project"})
    code, out = run(monkeypatch, capsys, "query-reports", "--project", "p", "--scope", "project")
    assert code == 0 and json.loads(out.out)["items"][0]["report_id"] == saved["report_id"]
    code, out = run(monkeypatch, capsys, "query-reports", "--location", "US")
    assert code == 0 and not json.loads(out.out)["items"]

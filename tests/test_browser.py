"""Offline Chromium regressions. Run with the optional browser dependency group."""

import threading

import pytest

from sounding import bq, catalog, ui
from conftest import table_row

sync_playwright = pytest.importorskip("playwright.sync_api").sync_playwright


@pytest.fixture(scope="module")
def chromium():
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        yield browser
        browser.close()


@pytest.fixture
def page(chromium, monkeypatch):
    errors = []
    def offline():
        errors.append("unexpected Google client")
        raise AssertionError(errors[-1])

    monkeypatch.setattr(bq, "client", offline)
    order = dict(dataset="p.shop", fqn="p.shop.orders", table_id="orders", type="TABLE",
                 num_bytes=30_000_000, storage={"total_logical": 30_000_000, "active_logical": 15_000_000},
                 partitioning="DAY:purchase_date", require_partition_filter=True)
    view = dict(dataset="p.shop", fqn="p.shop.recent", table_id="recent", type="VIEW",
                view_sql="SELECT 42 AS review_marker, '</pre><script>' AS literal")
    columns = [dict(fqn=order["fqn"], path=name, type=kind, mode="NULLABLE",
                    description="Example field") for name, kind in [
        ("id", "INT64"), ("purchase_date", "DATE"), ("delivery", "RECORD"),
        ("delivery.signed_for_by_customer", "BOOL")]]
    catalog.save_snapshot("p.shop", [order, view], columns, {
        "dataset": "p.shop", "routines_status": "harvested", "models_status": "harvested"})
    catalog.save_snapshot("p.inventory", [table_row("p.inventory.t", metadata_level="inventory", num_bytes=None)], [], {
        "dataset": "p.inventory", "routines_status": "not_requested", "models_status": "not_requested"})
    with ui.bind(0) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        tab = chromium.new_page()
        tab.set_default_timeout(8000)
        tab.on("pageerror", lambda error: errors.append(str(error)))
        try:
            tab.goto(f"http://127.0.0.1:{server.server_port}/")
            tab.locator('#list [data-fqn="p.shop.orders"]').wait_for()
            tab.locator(".catalog-card").wait_for()
            yield tab
        finally:
            tab.close()
            server.shutdown()
            thread.join(timeout=5)
            assert not errors


def open_orders(page):
    page.locator('#list [data-fqn="p.shop.orders"]').click()
    page.locator("#sql").wait_for()


def test_search_results_can_receive_keyboard_focus(page):
    first = page.locator("#list [data-fqn]").first
    assert first.get_attribute("href") == "#p.shop.orders"
    first.focus()
    page.keyboard.press("Enter")
    page.locator("#sql").wait_for()
    assert first.get_attribute("aria-current") == "page"
    assert page.locator("#detail h2").evaluate("e => document.activeElement === e")


def test_reload_preserves_same_table_draft(page):
    open_orders(page)
    draft = "SELECT id FROM `p.shop.orders` WHERE purchase_date = CURRENT_DATE()"
    page.locator("#sql").fill(draft)
    page.locator("#query-days").fill("7")
    page.locator("#refresh-catalog").click()
    page.wait_for_function("() => !document.querySelector('#refresh-catalog').disabled")
    assert page.locator("#sql").input_value() == draft
    assert page.locator("#query-days").input_value() == "7"


def test_partitioned_table_has_usable_starting_sql(page):
    open_orders(page)
    sql = page.locator("#sql").input_value()
    assert "WHERE" in sql.upper() and "purchase_date" in sql


def test_saved_view_definition_is_available(page):
    page.locator('#list [data-fqn="p.shop.recent"]').click()
    page.locator("#sql").wait_for()
    page.locator(".view-definition summary").click()
    code = page.locator(".view-definition pre").inner_text()
    assert "review_marker" in code and "</pre><script>" in code
    assert page.locator("#detail script").count() == 0
    page.evaluate("""Object.defineProperty(navigator, "clipboard", {
        value: {writeText: async text => {window.copied = text;}}})""")
    page.locator("#copy-view").click()
    page.locator("#copy-status", has_text="SQL copied").wait_for()
    assert page.evaluate("window.copied") == code


def test_unconfirmed_receipt_does_not_get_a_free_badge(page):
    open_orders(page)
    page.route("**/api/estimate", lambda r: r.fulfill(json={
        "bytes": None, "estimate_status": "unknown", "price_basis": "Unknown",
        "referenced_tables": [], "warnings": ["No dry-run confirmation."],
        "receipt": {"call": "jobs.insert (dry run)", "free": False,
                    "dry_run_confirmed": False, "billed_bytes": None}}))
    page.locator("#est").click()
    page.locator("#estout .receipt").wait_for()
    assert page.locator("#estout .chip.free").count() == 0


def test_narrow_screen_contains_wide_schema(page):
    page.set_viewport_size({"width": 390, "height": 844})
    open_orders(page)
    assert page.locator("#detail h2").bounding_box()["y"] < 350
    assert page.locator("#detail").evaluate("e => e.scrollWidth <= e.clientWidth + 1")
    assert page.locator(".schema-scroll").evaluate("e => e.scrollWidth > e.clientWidth")
    assert page.locator("#sql").bounding_box()["width"] <= 390
    assert page.locator("#results").is_hidden()
    page.locator("#sql").focus()
    assert page.locator("#detail").evaluate("e => e.scrollTop > 0")
    page.locator("#mobile-toggle").click()
    assert page.locator("#list .r.sel").is_visible()
    page.locator("#list .r.sel").click()
    page.wait_for_function("() => document.activeElement === document.querySelector('#detail h2')")
    assert page.locator("#detail h2").bounding_box()["y"] < 350


def test_mobile_refresh_status_stays_visible_while_exploring(page):
    page.set_viewport_size({"width": 390, "height": 844})
    open_orders(page)
    state = dict(id="external", status="running", phase="harvesting", projects=[], datasets=[],
                 started_at="2026-12-12T00:00:00Z", progress={"datasets_done": 2, "datasets_total": 4})
    page.route("**/api/refresh", lambda r: r.fulfill(json=state))
    page.evaluate("() => pollRefresh()")
    progress = page.locator("#refresh-banner progress")
    assert progress.is_visible() and progress.evaluate("e => e.position") == 0.5
    assert page.locator("#detail h2").bounding_box()["y"] < 350
    assert page.locator("body").evaluate("e => e.scrollWidth <= e.clientWidth")
    state.update(status="partial", message="Some datasets could not be read.")
    page.evaluate("() => pollRefresh()")
    page.locator("#refresh-banner .status-partial").wait_for()
    page.locator("#refresh-banner button").click()
    page.locator("#refresh-progress .err", has_text="Some datasets").wait_for()
    assert page.locator("#resume-import").is_visible()


def test_browser_back_returns_to_previous_selection(page):
    open_orders(page)
    page.locator('#list [data-fqn="p.shop.recent"]').click()
    page.locator("#detail h2", has_text="p.shop.recent").wait_for()
    page.go_back()
    page.locator("#detail h2", has_text="p.shop.orders").wait_for()
    assert page.url.endswith("#p.shop.orders")
    page.go_forward()
    page.locator("#detail h2", has_text="p.shop.recent").wait_for()
    page.evaluate('location.hash = "#p.shop.orders"')
    page.locator("#detail h2", has_text="p.shop.orders").wait_for()


def test_first_failed_import_offers_resume(page):
    failed = dict(id="first", status="failed", requested_datasets=["p.shop"],
                  requested_projects=[], projects=[], datasets=[], message="Synthetic failure",
                  started_at="2026-12-12T00:00:00Z", finished_at="2026-12-12T00:01:00Z")
    page.route("**/api/refresh", lambda r: r.fulfill(json=failed))
    page.locator('#app-menu [data-page="refresh"]').click()
    page.locator("#refresh-datasets").fill("p.shop")
    page.locator("#start-refresh").click()
    page.locator("#refresh-progress .status-failed").wait_for()
    assert page.locator("#resume-import").is_visible()


def test_background_completion_preserves_sql(page):
    open_orders(page)
    draft = "SELECT 123 AS unsaved"
    page.locator("#sql").fill(draft)
    page.locator("#sql").evaluate("e => e.setSelectionRange(7, 10)")
    state = dict(id="other-job", status="complete", started_at="2026-12-12T00:00:00Z",
                 finished_at="2026-12-12T00:01:00Z", datasets=[], projects=[])
    page.route("**/api/refresh", lambda r: r.fulfill(json=state))
    # Force a completion observation while the user is editing the table.
    page.evaluate("() => pollRefresh()")
    assert page.locator("#sql").input_value() == draft
    assert page.locator("#sql").evaluate("e => [document.activeElement === e,e.selectionStart,e.selectionEnd]") == [True, 7, 10]
    assert draft not in page.url and draft not in page.evaluate("JSON.stringify(history.state)")


def test_resume_discloses_saved_row_reads(page):
    state = dict(id="saved", status="interrupted", projects=[], datasets=[],
                 requested_projects=["p"], requested_datasets=[], include_preview_rows=True,
                 started_at="2026-12-12T00:00:00Z")
    page.route("**/api/refresh", lambda r: r.fulfill(json=state))
    page.evaluate("() => pollRefresh()")
    page.locator('#app-menu [data-page="refresh"]').click()
    page.locator("#resume-import").wait_for()
    progress = page.locator("#refresh-progress").inner_text().lower()
    assert "sample" in progress or "preview rows" in progress


def test_page_two_scope_scroll_and_navigation_survive_history_and_a_new_tab(page):
    catalog.save_snapshot("p.many", [table_row(f"p.many.shard_{i:03}") for i in range(125)], [])
    page.reload()
    page.locator('#tree [data-dataset="p.many"]').click()
    page.locator("#q").fill("shard")
    page.locator("#list mark", has_text="shard").first.wait_for()
    page.locator("#more").click()
    link = page.locator('#list [data-fqn="p.many.shard_116"]')
    link.scroll_into_view_if_needed()
    top = page.locator("#results").evaluate("e => e.scrollTop")
    assert top > 0
    with page.context.expect_page() as opened:
        link.click(modifiers=["ControlOrMeta"])
    other = opened.value
    try:
        other.locator("#detail h2", has_text="p.many.shard_116").wait_for(timeout=8000)
        assert page.url.endswith("#dataset/p.many")
    finally:
        other.close()
    link.click()
    page.locator("#sql").wait_for()
    page.go_back()
    link.wait_for()
    assert page.locator("#q").input_value() == "shard"
    assert page.locator("#scope").inner_text() == "p.many"
    assert page.locator("#list .r").count() == 125
    assert abs(page.locator("#results").evaluate("e => e.scrollTop") - top) < 4
    page.go_forward()
    page.locator("#detail h2", has_text="p.many.shard_116").wait_for()


def test_column_costs_keep_drafts_filters_and_clear_old_estimates(page):
    open_orders(page)
    with catalog.connect() as db:
        result = catalog.describe(db, "p.shop.orders")
    result["columns"][0]["scan_bytes"] = 123
    page.route("**/api/column-costs", lambda r: r.fulfill(json=result))
    page.route("**/api/estimate", lambda r: r.fulfill(json={
        "bytes": 10, "estimate_status": "estimated", "referenced_tables": [], "warnings": [],
        "receipt": {"call": "jobs.insert (dry run)", "free": True, "dry_run_confirmed": True, "billed_bytes": 0}}))
    draft = "SELECT 123 AS custom_draft"
    page.locator("#sql").fill(draft)
    page.locator("#query-project").fill("other")
    page.locator("#query-scope").select_option("project")
    page.locator("#query-rank").select_option("slot_ms")
    page.locator("#est").click()
    page.locator("#estout .chip.free").wait_for()
    page.locator("#costs").click()
    page.locator("#schema-body .cost", has_text="123 B").wait_for()
    assert page.locator("#sql").input_value() == draft
    assert page.locator("#query-project").input_value() == "other"
    assert page.locator("#query-scope").input_value() == "project"
    assert page.locator("#query-rank").input_value() == "slot_ms"
    assert page.locator("#estout").text_content() == ""
    page.locator('#list [data-fqn="p.shop.recent"]').click()
    page.locator("#detail h2", has_text="p.shop.recent").wait_for()
    assert draft not in page.locator("#sql").input_value()
    assert page.locator("#query-project").input_value() == ""
    page.go_back()
    page.locator("#detail h2", has_text="p.shop.orders").wait_for()
    assert page.locator("#sql").input_value() == draft


def test_failed_reload_keeps_editor_and_shows_error(page):
    open_orders(page)
    page.locator("#sql").fill("SELECT keep_me")
    page.route("**/api/table?*", lambda r: r.fulfill(status=404, json={"error": "Not in the latest snapshot."}))
    page.locator("#refresh-catalog").click()
    page.locator("#table-status", has_text="Not in the latest snapshot.").wait_for()
    assert page.locator("#sql").input_value() == "SELECT keep_me"


def test_inventory_coverage_even_without_hits_and_no_implicit_hydration(page):
    page.locator('#tree [data-dataset="p.inventory"]').click()
    page.locator("#detail h2", has_text="inventory").wait_for()
    detail = page.locator("#detail").inner_text().lower()
    assert "routines not requested" in detail and "0 routines" not in detail
    assert "models not requested" in detail
    page.locator("#q").fill("not_in_metadata")
    page.locator("#list .empty", has_text="No tables match").wait_for()
    assert "searched by name only" in page.locator("#count").inner_text()
    assert "known" in page.locator("#stats").inner_text()


def test_loading_schema_refreshes_name_only_results_and_catalog_totals(page, monkeypatch):
    from test_bq import fake_client, remote_table
    c = fake_client(monkeypatch)
    c.get_table.side_effect = None
    c.get_table.return_value = remote_table(tableReference={"projectId": "p", "datasetId": "inventory", "tableId": "t"})
    link = page.locator('#list [data-fqn="p.inventory.t"]')
    assert "Name only" in link.inner_text()
    page.locator("#stats", has_text="2 missing sizes").wait_for()
    link.click()
    page.locator("#load-metadata").click()
    page.locator("#schema-body tr", has_text="id").wait_for()
    page.wait_for_function("() => !document.querySelector('#count').textContent.includes('name only')")
    assert "Name only" not in link.inner_text()
    # The view still has no known size after loading the other table.
    page.locator("#stats", has_text="1 missing size").wait_for()
    assert page.locator("#list .r.sel").get_attribute("data-fqn") == "p.inventory.t"
    c.get_table.assert_called_once_with("p.inventory.t")
    c.list_rows.assert_not_called()


def test_no_saved_project_snapshots_make_no_claim_about_access(page):
    with catalog.connect(write=True) as db:
        db.execute("INSERT INTO projects VALUES ('unavailable', current_timestamp)")
    page.locator("#refresh-catalog").click()
    page.locator('#tree [data-project="unavailable"]').click()
    page.locator("#detail .desc", has_text="No dataset snapshots").wait_for()
    assert "No accessible" not in page.locator("#detail").inner_text()


def test_field_description_search_highlights_matching_schema_and_jumps(page):
    page.locator("#q").fill("Example field")
    page.locator("#list .cols", has_text="description").first.wait_for()
    open_orders(page)
    assert page.locator("#schema-body tr.match").count() == 4
    page.locator("#jump-column").click()
    assert page.locator("#schema-body tr.match").first.evaluate("e => document.activeElement === e")
    assert "logical 30.0 MB" in page.locator("#detail").inner_text()
    page.locator("#q").fill("signed_for")
    page.locator("#list mark", has_text="signed_for").wait_for()
    assert page.locator("#schema-body tr.match").count() == 1


def test_cost_report_empty_partial_and_complete(page):
    base = {"hours": 24, "job_count": 0, "project": "p", "jobs": [], "warnings": [],
            "since": "2026-12-12T00:00:00Z", "until": "2026-12-13T00:00:00Z"}
    reports = iter([base | {"complete": False, "unreachable": ["europe-west5"],
                           "billed_bytes": None, "usd_on_demand": None},
                    base | {"complete": True, "billed_bytes": 0, "usd_on_demand": 0}])
    page.route("**/api/cost-report", lambda r: r.fulfill(json=next(reports)))
    for complete in [False, True]:
        page.locator('#app-menu [data-page="report"]').click()
        page.locator("#load-report").click()
        page.locator(".report-total").wait_for()
        text = page.locator("#detail").inner_text()
        if complete:
            assert "$0" in text and "No jobs returned" in text
        else:
            assert "europe-west5" in text and "Window total unknown" in text and "$0" not in text
            assert not page.locator("#detail .receipt").count()


def test_saved_reports_are_read_only_filterable_and_escaped(page):
    requests = []
    page.on("request", lambda req: requests.append((req.method, req.url)))
    report = catalog.save_workload_report({"status": "complete", "project": "demo", "location": "EU",
        "scope": "project", "job_project": "billed", "total_candidates": 1,
        "receipt": {"job_id": "scan-id", "billed_bytes": 65},
        "opportunities": [{"statement_type": "SELECT", "executions": 4,
            "findings": [{"signal": "slot_contention", "next_step": "</p><script>"}],
            "sample_jobs": [{"job_id": "representative-id"}]}]})
    catalog.save_workload_report({"status": "failed", "project": "other", "location": "US", "scope": "user",
                                  "error": "Check the job", "receipt": {"requested_job_id": "pending-id"}})
    page.locator('#app-menu [data-page="report"]').click()
    page.locator("[data-saved-reports]").click()
    page.locator(".saved-report", has_text="other").click()
    page.locator("#detail code", has_text="pending-id").first.wait_for()
    assert "Check the job" in page.locator("#detail").inner_text()
    page.locator("[data-saved-reports]").click()
    page.locator("#saved-location").fill("EU")
    page.locator("#saved-filters button").click()
    page.locator(".saved-report", has_text="demo").click()
    page.locator("#detail code", has_text="representative-id").wait_for()
    assert report["report_id"] in page.url
    assert "scan-id" in page.locator("#detail").inner_text()
    assert not page.locator("#detail script").count()
    page.go_back()
    page.locator(".saved-report").first.wait_for()
    assert page.locator("#saved-location").input_value() == "EU"
    assert page.locator(".saved-report").count() == 1
    assert all(method == "GET" for method, _ in requests)

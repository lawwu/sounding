import datetime as dt
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pytest

from sounding import catalog
from sounding.errors import CatalogBusy, CatalogVersionError, MissingTable, SoundingError
from conftest import column_row, table_row


def test_latest_snapshot_and_deleted_tables(seed):
    seed([table_row(num_rows=10), table_row("p.d.deleted")], [column_row("sale_price")])
    seed([table_row(num_rows=20)], [column_row("new_column")])
    seed([table_row("p.other.t")], [], "p.other")
    with catalog.connect() as con:
        assert catalog.describe(con, "p.d.t")["num_rows"] == 20
        assert catalog.search(con, "sale_price")["items"] == []
        assert catalog.describe(con, "p.d.t")["columns"][0]["path"] == "new_column"
        with pytest.raises(MissingTable):
            catalog.describe(con, "p.d.deleted")
        assert catalog.stats(con)["tables"] == 2


def test_empty_snapshot_stays_current_and_counts_dataset(seed):
    seed()
    seed([], [])
    with catalog.connect() as con:
        assert catalog.search(con)["items"] == []
        stats = catalog.stats(con)
        assert stats["datasets"] == 1 and stats["tables"] == 0
        assert stats["harvested_at"].endswith("+00:00")


def test_arrow_names_null_fields_empty_schema_and_utc(seed):
    source = table_row(description=None, num_rows=None, num_bytes=None)
    reordered = dict(reversed(list(source.items())))
    seed([reordered], [])
    with catalog.connect() as con:
        con.execute("SET TimeZone = 'America/Los_Angeles'")
        t = catalog.describe(con, "p.d.t")
        assert t["created"] == "2026-01-01T00:00:00+00:00"
        assert t["modified"] == "2026-01-02T00:00:00+00:00"
        assert t["dataset"] == "p.d" and t["type"] == "TABLE"
        assert t["columns"] == [] and t["description"] is None
        assert t["full_scan_usd"] is None


def test_failed_insert_rolls_back_entire_snapshot(seed):
    seed()
    with pytest.raises(duckdb.ConstraintException):
        seed([table_row(num_rows=999)], [column_row(), column_row()])
    with catalog.connect() as con:
        assert con.execute("SELECT count(*) FROM snapshots").fetchone()[0] == 1
        assert catalog.describe(con, "p.d.t")["num_rows"] == 10
    assert seed() == 2


def test_concurrent_writers_allocate_unique_ids(seed):
    with ThreadPoolExecutor(4) as pool:
        ids = list(pool.map(lambda i: seed([table_row(f"p.d{i}.t")], [], f"p.d{i}"), range(4)))
    assert sorted(ids) == [1, 2, 3, 4]
    seed([table_row("p.d0.new")], [], "p.d0")
    with catalog.connect() as con:
        tables = [r["table"] for r in catalog.search(con)["items"]]
        assert len(tables) == 4 and "p.d0.t" not in tables and "p.d0.new" in tables


def test_literal_substring_search(seed):
    seed([table_row(description="50% off")], [column_row("sale_price"), column_row("saleXprice")])
    with catalog.connect() as con:
        assert catalog.search(con, "sale_price")["items"][0]["matched_columns"] == ["sale_price"]
        assert catalog.search(con, "%")["items"][0]["matched_columns"] == []
        assert catalog.search(con, "\\")["items"] == []
        assert catalog.search(con, "' OR 1=1 --")["items"] == []


def test_search_pagination_and_bounded_matches(seed):
    seed([table_row(f"p.d.shard_{i:03}") for i in range(205)],
         [column_row(f"hits.child_{j:03}", f"p.d.shard_{i:03}") for i in range(205) for j in range(100)])
    with catalog.connect() as con:
        pages = [catalog.search(con, "hits", limit=100, offset=i) for i in (0, 100, 200)]
    assert [len(p["items"]) for p in pages] == [100, 100, 5]
    assert [p["next_offset"] for p in pages] == [100, 200, None]
    names = [r["table"] for p in pages for r in p["items"]]
    assert len(set(names)) == 205
    assert all(len(r["matched_columns"]) == 20 and r["matched_column_count"] == 100 for p in pages for r in p["items"])
    assert len(json.dumps(pages[0])) < 100_000


@pytest.mark.parametrize("limit,offset", [(0, 0), (101, 0), (1, -1), (True, 0)])
def test_search_bounds(limit, offset):
    with catalog.connect() as con, pytest.raises(SoundingError):
        catalog.search(con, limit=limit, offset=offset)


def test_prices_preserve_unknowns_and_include_table_minimums(seed):
    assert catalog.usd(None) is None
    assert catalog.billing_range(0) is None
    assert catalog.billing_range(1) == {"min": catalog.usd(10 * 2**20), "max": catalog.usd(10 * 2**20)}
    estimate = catalog.billing_range(1000 * 1024, 1000)
    assert estimate is not None
    assert estimate["min"] == catalog.usd(1000 * 10 * 2**20)
    cost = catalog.billing_range(100 * 2**20, 2)
    assert cost == {"min": catalog.usd(100 * 2**20), "max": catalog.usd(110 * 2**20)}
    seed([table_row(type="VIEW", num_bytes=None)], [])
    with catalog.connect() as con:
        assert catalog.describe(con, "p.d.t")["full_scan_usd"] is None
        assert catalog.search(con)["items"][0]["full_scan_usd"] is None


def test_legacy_catalog_is_moved_aside_and_replaced(tmp_path, capsys):
    path = tmp_path / "legacy.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE TABLE snapshots(snapshot_id INT, taken_at TIMESTAMP, dataset VARCHAR)")
        con.execute("INSERT INTO snapshots VALUES (1, '2026-01-01', 'p.d')")
    before = path.read_bytes()
    with catalog.connect(path) as con:
        assert catalog.stats(con)["tables"] == 0
    moved = [p for p in tmp_path.glob("legacy.v1-*.duckdb")]
    assert len(moved) == 1 and moved[0].read_bytes() == before
    assert "moved it to" in capsys.readouterr().err
    with catalog.connect(path) as con:  # the fresh catalog is reused, not moved again
        assert catalog.stats(con)["datasets"] == 0
    assert len(list(tmp_path.glob("legacy.v*-*.duckdb"))) == 1


def test_newer_catalog_is_refused_untouched(tmp_path):
    path = tmp_path / "future.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE TABLE catalog_meta (version INTEGER); INSERT INTO catalog_meta VALUES (99)")
    before = path.read_bytes()
    with pytest.raises(CatalogVersionError, match="newer"):
        with catalog.connect(path):
            pass
    assert path.read_bytes() == before and list(tmp_path.glob("future.v*")) == []


@pytest.mark.parametrize("replace", [False, True])
def test_long_lived_process_rechecks_schema_on_read_and_write(seed, tmp_path, replace):
    seed()
    path = catalog.CATALOG
    if replace:
        replacement = tmp_path / "updated.duckdb"
        with catalog.connect(replacement):
            pass
        replacement.replace(path)
    with duckdb.connect(str(path)) as con:
        con.execute("UPDATE catalog_meta SET version = ?", [catalog.SCHEMA_VERSION + 1])
    before = path.read_bytes()
    with pytest.raises(CatalogVersionError, match="newer"):
        with catalog.connect():
            pytest.fail("future catalog was exposed")
    with pytest.raises(CatalogVersionError, match="newer"):
        seed()
    assert path.read_bytes() == before


def test_other_process_waits_for_connection_and_then_succeeds(seed):
    seed()
    env = dict(os.environ, SOUNDING_CATALOG=str(catalog.CATALOG))
    with catalog.connect(write=True):
        child = subprocess.Popen([sys.executable, "-c",
            "from sounding import catalog; print('ready',flush=True);\nwith catalog.connect() as c: print(catalog.stats(c)['tables'])"],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            assert child.stdout is not None
            assert child.stdout.readline().strip() == "ready"
            with pytest.raises(subprocess.TimeoutExpired):
                child.communicate(timeout=0.2)
        except BaseException:
            child.kill()
            child.communicate()
            raise
    out, err = child.communicate(timeout=10)
    assert child.returncode == 0, err
    assert out.strip() == "1"


def test_lock_timeout_has_safe_error(seed, monkeypatch):
    seed()
    monkeypatch.setattr(catalog, "LOCK_TIMEOUT", 0.01)
    with catalog.connect(), pytest.raises(CatalogBusy, match="Catalog is busy"):
        with catalog.connect():
            pass


def _schema(path):
    with duckdb.connect(str(path), read_only=True) as con:
        return con.execute("""SELECT table_name, column_name, data_type FROM duckdb_columns() WHERE NOT internal AND schema_name = 'main'
                              ORDER BY table_name, column_index""").fetchall()


def test_v2_catalog_is_upgraded_in_place(tmp_path, capsys):
    path = tmp_path / "v2.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute(catalog.SCHEMA_V2)
        con.execute("INSERT INTO snapshots VALUES (1, '2026-01-01 00:00:00+00', 'p.d')")
        con.execute("""INSERT INTO tables (snapshot_id, dataset, table_id, fqn, type, num_rows, num_bytes)
                       VALUES (1, 'p.d', 't', 'p.d.t', 'TABLE', 5, 100)""")
        con.execute("INSERT INTO columns (snapshot_id, fqn, path, type, mode) VALUES (1, 'p.d.t', 'id', 'INT64', 'NULLABLE')")
    with catalog.connect(path) as con:
        t = catalog.describe(con, "p.d.t")
        d = catalog.describe_dataset(con, "p.d")
        assert catalog.stats(con) | {"harvested_at": None} == {
            "datasets": 1, "tables": 1, "bytes": 100, "known_bytes": 100, "unknown_size_tables": 0,
            "harvested_at": None, "routines": 0, "routines_complete": False}
    assert f"upgraded the catalog to schema {catalog.SCHEMA_VERSION}" in capsys.readouterr().err
    assert list(tmp_path.glob("v2.v*")) == []  # upgraded, not moved aside
    assert t["num_rows"] == 5 and t["columns"][0]["path"] == "id"
    assert t["storage"] is None and t["labels"] is None and t["columns"][0]["policy_tags"] is None
    assert d["routines_status"] is None and d["tables"] == 1  # harvested before routines existed
    fresh = tmp_path / "fresh.duckdb"
    with catalog.connect(fresh):
        pass
    assert _schema(path) == _schema(fresh)


def test_failed_migration_leaves_v2_catalog_intact(tmp_path, monkeypatch):
    path = tmp_path / "v2.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute(catalog.SCHEMA_V2)
    before = _schema(path)
    monkeypatch.setitem(catalog.MIGRATIONS, 2, catalog.MIGRATIONS[2] + "\nSELECT no_such_function();")
    with pytest.raises(duckdb.Error):
        with catalog.connect(path):
            pass
    assert _schema(path) == before


def test_browse_groups_latest_snapshots_and_keeps_empty_datasets(seed):
    seed([table_row('p.shared.old')], [], dataset='p.shared')
    seed([], [], dataset='p.shared')
    seed([table_row('other.shared.live', num_bytes=None)], [], dataset='other.shared')
    seed([table_row('p.second.live')], [], dataset='p.second')
    with catalog.connect() as con:
        tree = catalog.browse(con)['projects']
    assert [p['project'] for p in tree] == ['other', 'p']
    assert tree[0]['datasets'][0]['dataset'] == 'other.shared'
    assert tree[0]['datasets'][0]['bytes'] is None
    assert tree[1]['tables'] == 1
    empty = tree[1]['datasets'][1]
    assert empty['dataset'] == 'p.shared' and empty['dataset_id'] == 'shared'
    assert empty['tables'] == 0 and empty['harvested_at'].endswith('+00:00')
    assert empty['location'] is None  # Older snapshots without dataset metadata work.


def test_scoped_search_combines_exact_identity_text_and_pagination(seed):
    for ds in ['p.d', 'p.d_extra', 'p2.d']:
        seed([table_row(f'{ds}.a'), table_row(f'{ds}.b')], [], dataset=ds)
    with catalog.connect() as con:
        assert len(catalog.search(con, project='p')['items']) == 4
        first = catalog.search(con, dataset='p.d', limit=1)
        second = catalog.search(con, dataset='p.d', limit=1, offset=first['next_offset'])
        assert [first['items'][0]['table'], second['items'][0]['table']] == ['p.d.a', 'p.d.b']
        assert second['next_offset'] is None
        assert [r['table'] for r in catalog.search(con, q='b', project='p', dataset='p.d')['items']] == ['p.d.b']
        assert catalog.search(con, project='p2', dataset='p.d')['items'] == []
        assert catalog.search(con, project="p' OR 1=1 --")['items'] == []
        with pytest.raises(ValueError):
            catalog.search(con, dataset=None)  # ty: ignore[invalid-argument-type] -- exercise runtime validation


def test_export_refuses_missing_or_reused_table_identity(seed):
    seed()
    with catalog.connect() as con:
        key, = catalog.export_keys(con)
        for changed in [key._replace(table_snapshot_id=999), key._replace(fqn="other.d.t"),
                        key._replace(harvested_at=key.harvested_at + dt.timedelta(days=1))]:
            with pytest.raises(CatalogVersionError, match="partial export"):
                catalog.export_tables(con, [changed])


def test_page_formatting_happens_outside_lock_without_decoding_saved_data(seed, monkeypatch):
    seed([table_row("p.d.a", preview_rows=[{"v": "private"}]), table_row("p.d.b")],
         [column_row("shared", "p.d.a", scan_bytes=45), column_row("shared", "p.d.b")])
    with catalog.connect() as con:
        expected = [{k: v for k, v in catalog.describe(con, name).items()
                     if not k.startswith("preview_") and k != "recommendations"} for name in ("p.d.a", "p.d.b")]
        decoded = []
        decode = catalog._decode
        monkeypatch.setattr(catalog, "_decode", lambda key, value: decoded.append(key) or decode(key, value))
        page = catalog.export_tables(con, catalog.export_keys(con))
        assert not decoded
    assert list(page) == expected
    assert "preview_rows" not in decoded


def test_search_explains_field_and_late_description_matches_and_inventory_scope(seed):
    seed([table_row("p.d.a"), table_row("p.d.b"), table_row("p.d.inv", metadata_level="inventory"),
          table_row("p.d.c", description="x" * 1200 + "Hello 100%")],
         [column_row("price", "p.d." + name, description="Hello 100%") for name in "ab"])
    seed([table_row("p.other.inv", metadata_level="inventory")], [], dataset="p.other")
    with catalog.connect() as con:
        miss = catalog.search(con, "not-present", dataset="p.d")
        assert miss == {"items": [], "inventory_tables": 1, "next_offset": None}
        assert catalog.search(con, "anything", project="unrelated")["inventory_tables"] == 0
        assert catalog.search(con, offset=80)["inventory_tables"] == 2
        assert catalog.search(con, "inv")["items"][0]["metadata_level"] == "inventory"
        a, b, c = catalog.search(con, "HELLO 100%")["items"]
        assert a["matched_columns"] == b["matched_columns"] == ["price"]
        assert b["metadata_level"] == "full"
        assert "Hello 100%" in c["description"] and len(c["description"]) <= 1000
        assert catalog.export_keys(con, "HELLO 100%") == []  # Export still matches names only.


@pytest.mark.parametrize("sizes,known,total,missing", [
    ([], 0, 0, 0), ([0], 0, 0, 0), ([None], None, None, 1),
    ([10, None], 10, None, 1), ([10, 20], 30, 30, 0)])
def test_size_coverage(seed, sizes, known, total, missing):
    seed([table_row(f"p.d.t{i}", num_bytes=n) for i, n in enumerate(sizes)], [])
    with catalog.connect() as con:
        stats = catalog.stats(con)
        assert (stats["known_bytes"], stats["bytes"], stats["unknown_size_tables"]) == (known, total, missing)
        dataset = catalog.browse(con)["projects"][0]["datasets"][0]
        assert dataset["unknown_size_tables"] == missing
        if sizes:
            assert dataset["bytes"] == total and dataset["known_bytes"] == known


def test_optional_metadata_coverage_distinguishes_unknown_from_empty():
    for ds, status in [("a.denied", "denied"), ("b.empty", "harvested"), ("a.names", "not_requested")]:
        catalog.save_snapshot(ds, [], [], {"dataset": ds, "routines_status": status, "models_status": status})
    with catalog.connect() as con:
        partial, complete = catalog.browse(con)["projects"]
        assert partial["routines"] == complete["routines"] == 0
        assert not partial["routines_complete"] and not partial["models_complete"]
        assert complete["routines_complete"] and complete["models_complete"]
        assert [d["routines_status"] for d in partial["datasets"]] == ["denied", "not_requested"]
        assert not catalog.stats(con)["routines_complete"]


def test_routine_search_includes_latest_coverage_even_without_matches():
    catalog.save_snapshot("p.legacy", [], [])
    for ds, status in [("p.empty", "denied"), ("p.empty", "harvested"), ("p.inventory", "not_requested"),
                       ("p.denied", "denied"), ("p.restricted", "denied")]:
        catalog.save_snapshot(ds, [], [], {"dataset": ds, "routines_status": status})
    with catalog.connect() as con:
        page = catalog.search_routines(con, "missing")
        assert not page["items"] and page["next_offset"] is None
        assert page["coverage"] == {"unknown": 1, "harvested": 1, "not_requested": 1, "denied": 2}

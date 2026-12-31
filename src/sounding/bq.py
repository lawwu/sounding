"""Every BigQuery call that feeds the local catalog. `source` holds the reads that need no catalog.

Metadata, previews and user-SQL dry runs are free. Two operations can be billed, each only
on explicit opt-in and under a byte cap: the workload scan, which executes fixed
INFORMATION_SCHEMA SQL, and compare_queries, which executes the two SELECTs it is given.
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import logging
import json
import math
import hashlib
import os
import re
import sys
import threading
import uuid
from contextlib import ExitStack, closing, contextmanager, nullcontext
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from google.api_core.exceptions import BadRequest, Forbidden, NotFound, GoogleAPIError, TooManyRequests
from google.auth.exceptions import GoogleAuthError
from google.cloud import bigquery
from requests.exceptions import RequestException

from . import catalog, compare, workload, recommendations
from .progress import Quiet
from .errors import SoundingError, integer, text, public_error
from .source import (PRICING_DOC, STORAGE_FIELDS, TABLE_DROP, _int, _iso, _ms, _partitioning, _ref,  # noqa: F401
                     flatten, free_api_receipt, slot_ms, sql_type, table_record)

JOB_PROJECT = os.environ.get("SOUNDING_JOB_PROJECT")
GET_TABLE_WORKERS = 16  # concurrent tables.get / routines.get calls within one dataset
DATASET_WORKERS = 4     # datasets harvested at once; up to 4 x 16 requests in flight
DRY_RUN_WORKERS = 16    # concurrent column-cost dry runs, well under BigQuery's per-user API rate
MAX_SQL_LENGTH = 100_000
PRICE_BASIS = "US on-demand scan list price ($6.25/TiB); excludes free tier, discounts and other services."
COST_REPORT_MAX_HOURS = 180 * 24  # BigQuery keeps job history for 180 days
COST_REPORT_MAX_JOBS = 1000
PSEUDO_PARTITION_COLUMNS = {"_PARTITIONTIME", "_PARTITIONDATE"}  # ingestion-time partitioning
SAMPLE_ROWS = 10
SAMPLE_BYTES = 256 * 1024  # stored UTF-8 JSON per table, not a network transfer cap


def client() -> bigquery.Client:
    return bigquery.Client(project=JOB_PROJECT)


def dataset_reference(dataset: str, default_project: str | None = None) -> bigquery.DatasetReference:
    text(dataset, "dataset", 1300)
    try:
        ref = bigquery.DatasetReference.from_string(dataset, default_project=default_project)
    except ValueError as error:
        raise SoundingError("Use a fully qualified dataset: project.dataset.") from error
    if not ref.project or not re.fullmatch(r"[A-Za-z0-9_]{1,1024}", ref.dataset_id):
        raise SoundingError("Dataset names must contain only letters, digits and underscores.")
    return ref


def project_identity(requested: str, resolved: str) -> str:
    """BigQuery may return a canonical project ID for a requested project number."""
    workload.identifier(resolved, "project")
    if resolved != requested and (not requested.isdecimal() or resolved.isdecimal()):
        raise SoundingError("Discovery returned a dataset outside the selected project.")
    return resolved


def _canonical_dataset(ref, resource):
    if not ref.project.isdecimal():
        return ref
    identity = resource["datasetReference"]
    if identity["datasetId"] != ref.dataset_id:
        raise SoundingError("The returned dataset does not match the selected dataset.")
    return bigquery.DatasetReference(project_identity(ref.project, identity["projectId"]), ref.dataset_id)


def dataset_project(dataset: str) -> str:
    """Resolve an explicit numeric target before matching project-qualified filters."""
    ref = dataset_reference(dataset)
    with closing(client()) as c:
        return _canonical_dataset(ref, c.get_dataset(ref, timeout=30).to_api_repr()).project


def project_datasets(project: str, *, include_hidden=False) -> dict:
    """Discover accessible datasets; hidden names require explicit inclusion."""
    workload.identifier(project, "project")
    c = client()
    datasets, unreachable = [], set()
    try:
        for page in c.list_datasets(project=project, page_size=1000, timeout=30, include_all=include_hidden).pages:
            unreachable.update((page._raw_page or {}).get("unreachable", []))
            datasets.extend(f"{project_identity(project, d.project)}.{d.dataset_id}" for d in page)
    finally:
        c.close()
    return {"datasets": sorted(set(datasets)), "unreachable": sorted(unreachable),
            "receipt": free_api_receipt("datasets.list")}


# Fields dropped before a REST resource is stored. View SQL is stored in its own
# column. Pass the original schema through to the catalog writer, which stores it
# once by content hash so newer field metadata survives without per-table copies.
# Dataset `access` lists the people and groups with access (emails),
# which a metadata catalog has no reason to keep.
DATASET_DROP = {"access", "etag", "selfLink", "id", "kind"}
ROUTINE_DROP = {"etag"}
def dataset_record(r: dict, dataset: str, routines_status: str) -> dict:
    return {"dataset": dataset, "location": r.get("location"), "friendly_name": r.get("friendlyName"),
            "description": r.get("description"), "labels": r.get("labels") or {},
            "created": _ms(r.get("creationTime")), "modified": _ms(r.get("lastModifiedTime")),
            "default_table_expiration_ms": _int(r.get("defaultTableExpirationMs")),
            "default_partition_expiration_ms": _int(r.get("defaultPartitionExpirationMs")),
            "storage_billing_model": r.get("storageBillingModel"),
            "max_time_travel_hours": _int(r.get("maxTimeTravelHours")), "routines_status": routines_status,
            "resource": {k: v for k, v in r.items() if k not in DATASET_DROP}}


def routine_record(r: dict, dataset: str) -> dict:
    ref = r["routineReference"]
    return {"dataset": dataset, "routine_id": ref["routineId"], "fqn": _ref(ref, "routineId"),
            "type": r.get("routineType"), "language": r.get("language"),
            "arguments": [{"name": a.get("name"), "type": sql_type(a.get("dataType")),
                           "mode": a.get("mode"), "kind": a.get("argumentKind")} for a in r.get("arguments", [])],
            "return_type": sql_type(r.get("returnType")) or (
                "TABLE<" + ", ".join(f"{c['name']} {sql_type(c.get('type'))}" for c in r["returnTableType"]["columns"]) + ">"
                if r.get("returnTableType") else None),
            "description": r.get("description"), "definition": r.get("definitionBody"),
            "created": _ms(r.get("creationTime")), "modified": _ms(r.get("lastModifiedTime")),
            "resource": {k: v for k, v in r.items() if k not in ROUTINE_DROP}}


OPTIONAL_ERRORS = (GoogleAPIError, GoogleAuthError, RequestException)


def metadata_failure(error):
    status = "denied" if isinstance(error, Forbidden) else "quota" if isinstance(error, TooManyRequests) else "unavailable"
    return status, {"denied": "Access was denied for this metadata.", "quota": "The metadata read quota was reached.",
                    "unavailable": "This metadata could not be read during refresh."}[status]


def model_record(r, dataset, status="harvested", message=None):
    ref = r["modelReference"]
    def columns(key):
        return [{"name": c.get("name"), "type": sql_type(c.get("type"))} for c in r.get(key, [])] if key in r else None
    return {"dataset": dataset, "model_id": ref["modelId"], "fqn": _ref(ref, "modelId"),
            "type": r.get("modelType"), "friendly_name": r.get("friendlyName"), "description": r.get("description"),
            "labels": r.get("labels"), "location": r.get("location"), "created": _ms(r.get("creationTime")),
            "modified": _ms(r.get("lastModifiedTime")), "expires": _ms(r.get("expirationTime")),
            "feature_columns": columns("featureColumns"), "label_columns": columns("labelColumns"),
            "remote_info": r.get("remoteModelInfo"), "metadata_status": status, "metadata_message": message}


def row_access_policies(c, table):
    """Paginated REST adapter: the Python BigQuery SDK has no list method yet."""
    if table.table_type not in ("TABLE", "SNAPSHOT"):
        return {"row_access_policies": None, "row_access_policies_status": "not_applicable", "row_access_policies_message": None}
    ref = table.reference
    path = "/projects/{}/datasets/{}/tables/{}/rowAccessPolicies".format(
        *(quote(v, safe="") for v in (ref.project, ref.dataset_id, ref.table_id)))
    policies, token, seen = [], None, set()
    try:
        while True:
            params = {"pageSize": 1000}
            if token:
                params["pageToken"] = token
            page = c._call_api(retry=None, method="GET", path=path, query_params=params, timeout=30)
            # Do not call getIamPolicy or store membership/grantee lists.
            policies.extend({k: p[k] for k in ("rowAccessPolicyReference", "filterPredicate", "creationTime", "lastModifiedTime") if k in p}
                            for p in page.get("rowAccessPolicies", []))
            token = page.get("nextPageToken")
            if not token:
                return {"row_access_policies": policies, "row_access_policies_status": "harvested", "row_access_policies_message": None}
            if token in seen:
                return {"row_access_policies": None, "row_access_policies_status": "unavailable",
                        "row_access_policies_message": "Row policy pagination did not complete."}
            seen.add(token)
    except OPTIONAL_ERRORS as error:
        status, message = metadata_failure(error)
        return {"row_access_policies": None, "row_access_policies_status": status, "row_access_policies_message": message}


def harvest(datasets: list[str], progress: Quiet | None = None, *, include_preview_rows: bool = False, inventory_only: bool = False) -> dict:
    """Free metadata calls only, including models, row policies and cached recommendations.

    Datasets are crawled concurrently, each publishing its own snapshot, so a failure
    leaves only that dataset's previous snapshot current. Every dataset is attempted;
    if any failed, the first error is raised once the others finish. Returns a receipt
    counting the get calls made. None of them is a job.
    """
    if inventory_only:
        if include_preview_rows:
            raise SoundingError("Inventory mode cannot include preview rows; load a sample explicitly later.")
        return harvest_inventory(datasets, progress)
    progress = progress or Quiet()
    # Fail early on unsupported catalogs, but release the connection before network I/O.
    with catalog.connect():
        pass
    with closing(progress), closing(client()) as c:
        return _harvest(c, datasets, progress, include_preview_rows)


def _harvest(c: bigquery.Client, datasets, progress, include_preview_rows):
    # Validate and deduplicate aliases before any network call.
    refs = list(dict.fromkeys(dataset_reference(ds, c.project) for ds in datasets))
    counts = {"datasets.get": 0, "tables.get": 0, "routines.get": 0, "models.get": 0}
    coverage = {}
    counts_lock = threading.Lock()
    claimed = set()
    progress.add(len(refs))  # one unit per dataset's list calls; tables and routines add theirs

    def crawl(ref) -> None:
        dataset_resource = c.get_dataset(ref).to_api_repr()
        ref = _canonical_dataset(ref, dataset_resource)
        ds = str(ref)
        with counts_lock:
            counts["datasets.get"] += 1
            if ds in claimed:
                progress.advance()
                return
            claimed.add(ds)
        table_refs = [i.reference for i in c.list_tables(ds)]
        progress.add(len(table_refs))
        with ThreadPoolExecutor(GET_TABLE_WORKERS) as pool:
            def get_table(r):
                try:
                    return c.get_table(r)
                except NotFound:  # deleted between tables.list and tables.get
                    progress.log(f"{ds}: {r.table_id} disappeared during the harvest; skipped")
                    return None
                finally:
                    progress.advance()
            fetched = [t for t in pool.map(get_table, table_refs) if t is not None]
            try:
                routine_refs = [i.reference for i in c.list_routines(ds)]
                progress.add(len(routine_refs))
                def get_routine(r):
                    try:
                        return c.get_routine(r)
                    except NotFound:
                        progress.log(f"{ds}: routine {r.routine_id} disappeared during the harvest; skipped")
                        return None
                    finally:
                        progress.advance()
                routines = [r for r in pool.map(get_routine, routine_refs) if r is not None]
                routines_status = "harvested"
            except Forbidden:
                # Routine access is a separate permission; tables are still worth keeping.
                routines, routines_status = [], "denied"
            model_rows, models_status, models_message = [], "harvested", None
            try:
                # BigQuery disables retries when retry=None; its model method annotations omit None.
                listed_models = list(c.list_models(ds, page_size=1000, timeout=30, retry=None))  # ty: ignore[invalid-argument-type]
                progress.add(len(listed_models))
                def get_model(model):
                    try:
                        return model_record(c.get_model(model.reference, timeout=30, retry=None).to_api_repr(), ds)  # ty: ignore[invalid-argument-type]
                    except OPTIONAL_ERRORS as error:
                        return model_record(model.to_api_repr(), ds, *metadata_failure(error))
                    finally:
                        progress.advance()
                model_rows = list(pool.map(get_model, listed_models))
                if any(m["metadata_status"] != "harvested" for m in model_rows):
                    models_status, models_message = "partial", "Model inventory was saved, but some model details were unavailable."
            except OPTIONAL_ERRORS as error:
                models_status, models_message = metadata_failure(error)
            progress.add(len(fetched))
            def get_policies(table):
                try:
                    return row_access_policies(c, table)
                finally:
                    progress.advance()
            policy_rows = list(pool.map(get_policies, fetched))
        table_rows, col_rows = [], []
        for t, policies in zip(fetched, policy_rows):
            table, columns = table_record(t.to_api_repr(), ds)
            table.update(policies)
            table["preview_status"] = ("pending" if include_preview_rows else "not_requested") if t.table_type in ("TABLE", "SNAPSHOT") else "not_applicable"
            table_rows.append(table)
            col_rows += columns
        routine_rows = [routine_record(r.to_api_repr(), ds) for r in routines]
        dataset_row = dataset_record(dataset_resource, ds, routines_status) | {"models_status": models_status, "models_message": models_message}
        warnings = []
        pending = [(t, row["fqn"]) for t, row in zip(fetched, table_rows) if row["preview_status"] == "pending"]
        with ExitStack() as owner:
            sid = catalog.save_snapshot(ds, table_rows, col_rows, dataset_row, routine_rows, model_rows,
                                        sample_owner=owner if pending else None)
            progress.advance()  # Metadata is browseable before sample downloads finish.
            if pending:
                warnings.extend(_download_samples(c, sid, pending, progress))
        if models_status != "harvested":
            warnings.append(models_message)
        if routines_status != "harvested":
            warnings.append("Routine metadata access was denied.")
        denied_policies = sum(p["row_access_policies_status"] not in ("harvested", "not_applicable") for p in policy_rows)
        if denied_policies:
            warnings.append(f"Row-access policy metadata was unavailable for {denied_policies} table(s).")
        progress.add()
        try:
            if dataset_resource.get("location"):
                scopes = recommendations.refresh(c, ref.project, dataset_resource["location"])
                warnings.extend(f"{s['kind'].title()}: {s['message']}" for s in scopes if s["status"] != "harvested")
            else:
                warnings.append("Recommendations were not collected because the dataset location is unknown.")
        except Exception as error:
            # The dataset has already been published; optional service/cache failures
            # must not misreport it as a failed snapshot or discard useful metadata.
            logging.warning("Recommendation refresh failed (%s)", type(error).__name__)
            warnings.append("Recommendation refresh did not complete; any previous cached results are retained.")
        finally:
            progress.advance()
        extra = f", {len(routine_rows)} routines" if routines_status == "harvested" else ", routines denied"
        progress.log(f"{ds}: {len(fetched)} tables, {len(col_rows)} column paths{extra}, {len(model_rows)} models (snapshot {sid})")
        with counts_lock:
            counts["tables.get"] += len(fetched)
            counts["routines.get"] += len(routines)
            counts["models.get"] += len(model_rows)
            coverage[ds] = {"status": "partial" if warnings else "complete", "warnings": warnings}

    errors = []
    with ThreadPoolExecutor(min(DATASET_WORKERS, len(refs)) or 1) as pool:
        futures = {pool.submit(crawl, ref): str(ref) for ref in refs}
        for future, ds in futures.items():
            try:
                future.result()
            except Exception as error:
                errors.append(error)
                progress.log(f"{ds}: failed ({type(error).__name__}); its previous snapshot stays current")
    if errors:
        raise errors[0]
    receipt = free_api_receipt("datasets.get", "tables.list", "tables.get", "routines.list", "routines.get",
                               "models.list", "models.get", "rowAccessPolicies.list", "recommendations.list", "insights.list",
                               *(["tabledata.list"] if include_preview_rows else []))
    receipt["source"] += " Recommender API reads are free (https://cloud.google.com/recommender/pricing); daily cached results may be reused."
    return receipt | {"get_calls": counts, "coverage": coverage}



def _download_samples(c, sid, pending, progress):
    def download(item):
        table, fqn = item
        try:
            sample = table_sample(c, table)
            if not catalog.save_sample(fqn, sid, sample, pending_only=True):
                return "superseded"
            return sample["preview_status"]
        except Exception as error:
            logging.warning("Sample import failed (%s)", type(error).__name__)
            return "failed"
        finally:
            progress.advance()

    progress.add(len(pending))
    with ThreadPoolExecutor(GET_TABLE_WORKERS) as pool:
        results = list(pool.map(download, pending))
    warnings = []
    unavailable = sum(status not in ("harvested", "superseded") for status in results)
    if unavailable:
        warnings.append(f"Row samples were unavailable for {unavailable} table(s).")
    if "superseded" in results:
        warnings.append("Some samples were skipped because newer data was already published.")
    if "failed" in results:
        warnings.append(f"Could not process or save {results.count('failed')} row sample(s).")
        try:
            catalog.fail_pending_samples(sid)
        except Exception as error:
            logging.warning("Sample status update failed (%s)", type(error).__name__)
            warnings.append("The final sample status could not be saved. Reload the table to retry.")
    return warnings


INVENTORY_FIELDS = "tableReference,type,numRows,numBytes,creationTime,lastModifiedTime,location,expirationTime"


def harvest_inventory(datasets, progress=None):
    """Small tables.get partial responses: no schemas, view SQL, samples or auxiliary APIs."""
    progress = progress or Quiet()
    with catalog.connect():
        pass
    c = client()
    coverage, calls = {}, 0
    try:
        for dataset in datasets:
            ref = dataset_reference(dataset, c.project)
            resource = c.get_dataset(ref).to_api_repr()
            ds = str(_canonical_dataset(ref, resource))
            if ds in coverage:
                continue
            refs = [i.reference for i in c.list_tables(ds)]
            progress.add(len(refs) + 1)
            def get(r):
                try:
                    path = f"/projects/{quote(r.project, safe='')}/datasets/{quote(r.dataset_id, safe='')}/tables/{quote(r.table_id, safe='')}"
                    result = c._call_api(retry=bigquery.DEFAULT_RETRY, method="GET", path=path,
                                         query_params={"fields": INVENTORY_FIELDS}, timeout=30)
                    # Also whitelist locally so a future API/library change cannot store full schemas.
                    result = {k:v for k,v in result.items() if k in INVENTORY_FIELDS.split(',')}
                    row, _ = table_record(result, ds)
                    return row | {"resource": None, "metadata_level": "inventory", "preview_status": "not_requested",
                                  "row_access_policies_status": "not_requested"}
                except NotFound:
                    return None
                finally:
                    progress.advance()
            with ThreadPoolExecutor(GET_TABLE_WORKERS) as pool:
                rows = [r for r in pool.map(get, refs) if r is not None]
            info = dataset_record(resource, ds, "not_requested") | {"models_status": "not_requested"}
            # Keep only small dataset identity/summary metadata in inventory mode.
            info['resource'] = None
            catalog.save_snapshot(ds, rows, [], info)
            calls += len(refs)
            coverage[ds] = {"status": "complete", "warnings": [], "metadata_level": "inventory"}
            progress.advance()
    finally:
        c.close()
        progress.close()
    return free_api_receipt("datasets.get", "tables.list", "tables.get") | {
        "get_calls": {"tables.get": calls}, "coverage": coverage, "metadata_level": "inventory",
        "warnings": ["Schemas, view SQL, routines, models, row policies and recommendations were not requested."]}


def load_table_metadata(fqn):
    """Hydrate explicitly, rejecting concurrent snapshot or table metadata changes."""
    text(fqn, "table")
    with catalog.connect() as con:
        previous = catalog.describe(con, fqn)
        revision = catalog.metadata_revision(con, fqn)
    c = client()
    try:
        remote = c.get_table(fqn)
        row, columns = table_record(remote.to_api_repr(), previous['dataset'])
        row.update(row_access_policies(c, remote))
        row['metadata_level'] = 'full'
        catalog.save_table_metadata(fqn, previous['snapshot_id'], row, columns, expected_revision=revision)
    finally:
        c.close()
    with catalog.connect() as con:
        return catalog.describe(con, fqn) | {"receipt": free_api_receipt("tables.get", "rowAccessPolicies.list")}


def dry_run_receipt(job) -> dict:
    """Evidence that a dry run cost nothing, copied from BigQuery's own response.

    google-cloud-bigquery replaces a job's properties with the server's response, so
    these fields are what BigQuery returned, not what Sounding sent. A dry run comes
    back with configuration.dryRun true, statistics.query.totalBytesBilled "0" and no
    job ID, because no job is created. Anything else is reported, never smoothed over.
    """
    props = job._properties
    billed = props.get("statistics", {}).get("query", {}).get("totalBytesBilled")
    receipt = {"call": "jobs.insert (dry run)",
               "dry_run_confirmed": props.get("configuration", {}).get("dryRun") is True,
               "billed_bytes": None if billed is None else int(billed),
               "job_id": props.get("jobReference", {}).get("jobId"),
               "job_project": props.get("jobReference", {}).get("projectId"),
               "source": "BigQuery's response: configuration.dryRun, statistics.query.totalBytesBilled, jobReference.jobId"}
    receipt["free"] = receipt["dry_run_confirmed"] and receipt["billed_bytes"] == 0 and receipt["job_id"] is None
    return receipt


def combine_receipts(receipts: list[dict]) -> dict:
    """One receipt for several dry runs, such as a table's column costs."""
    billed = [r.get("billed_bytes") for r in receipts]
    return {"call": "jobs.insert (dry run)", "calls": len(receipts),
            "dry_run_confirmed": all(r.get("dry_run_confirmed") is True for r in receipts),
            "billed_bytes": None if None in billed else sum(value for value in billed if value is not None),
            "jobs_created": sum(1 for r in receipts if r.get("job_id")),
            "free": all(r.get("free") is True for r in receipts),
            "source": "BigQuery's response to each dry run"}


_column_worker = threading.local()


@contextmanager
def _column_pool():
    """A dedicated pool shares one lazy client for just this batch of dry runs."""
    with ExitStack() as resources:
        lock = threading.Lock()
        shared = None

        def batch_client():
            nonlocal shared
            with lock:
                if shared is None:
                    shared = resources.enter_context(closing(client()))
                return shared

        def initialize():
            _column_worker.connect = batch_client

        with ThreadPoolExecutor(DRY_RUN_WORKERS, initializer=initialize) as pool:
            yield pool  # workers finish before the shared client closes


def dry_run(sql: str) -> dict:
    text(sql, "sql", MAX_SQL_LENGTH)
    # Every statement, INFORMATION_SCHEMA included, is submitted only as a dry run, which
    # BigQuery never bills or executes; test_every_query_is_serialized_as_a_dry_run guards it.
    connect = getattr(_column_worker, "connect", None)
    with (nullcontext(connect()) if connect else closing(client())) as c:
        job = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    return _estimate(job)


def _estimate(job) -> dict:
    receipt = dry_run_receipt(job)
    reported = job.total_bytes_processed
    stats = job._properties.get("statistics", {}).get("query", {})
    accuracy = _accuracy(stats)
    refs = [f"{r.project}.{r.dataset_id}.{r.table_id}" for r in job.referenced_tables]
    warnings = ["Dry-run estimates are not spending caps; data, pruning and runtime behavior can change costs."]
    reliable = job.statement_type == "SELECT" and reported is not None and reported > 0
    # Scripts, routines, external-service calls and incomplete byte estimates cannot be priced safely.
    reliable = reliable and accuracy in ("PRECISE", "UPPER_BOUND")
    reliable = reliable and not stats.get("referencedRoutines") and not stats.get("externalServiceCosts")
    if accuracy is None:
        warnings.append("BigQuery's response had no estimate-accuracy field, so the estimate is treated as unknown. "
                        "If every estimate says this, google-cloud-bigquery's response format has changed.")
    if not reliable and reported == 0 and refs and job.statement_type == "SELECT":
        warnings.append("Cost is unknown: BigQuery reported 0 bytes. The query may read no data, or it may read "
                        "external or row-level-secured tables whose cost a dry run cannot see.")
    elif not reliable:
        warnings.append("Cost is unknown: scripts, dynamic SQL, routines, external data and row-level security may be unestimated; zero reported bytes does not mean free execution.")
    complete_refs = job.statement_type == "SELECT" and len(refs) < 50
    price = catalog.billing_range(reported, len(refs)) if reliable and complete_refs else None
    if price and accuracy == "UPPER_BOUND":
        price["min"] = None
    if reliable and price is None:
        warnings.append("A scan-price range is unavailable because the referenced-table list may be incomplete.")
    if price and len(refs) > 1:
        warnings.append("Price is a range: the dry run does not report each table's share of billable bytes.")
    if not receipt["free"]:
        warnings.append("BigQuery's response did not confirm a free dry run (see receipt). Check `sounding cost-report`.")
    return {"bytes": reported if reliable else None, "reported_bytes": reported,
            "estimate_status": ("upper_bound" if accuracy == "UPPER_BOUND" else "estimated") if reliable else "unknown",
            "usd_on_demand": price["max"] if price and price["min"] == price["max"] else None,
            "usd_on_demand_range": price, "price_basis": PRICE_BASIS,
            "referenced_tables": refs, "referenced_tables_complete": complete_refs and reliable,
            "warnings": warnings, "receipt": receipt,
            "source": "dry run (free; never executes SQL)" if receipt["free"] else "dry run requested (free status unconfirmed)"}


def _accuracy(stats: dict) -> str | None:
    """statistics.query.totalBytesProcessedAccuracy from the REST response.

    google-cloud-bigquery exposes no public property for it, so this reads the raw
    response. A missing field makes every estimate unknown (safe, but useless), so it
    is logged and reported rather than silently defaulted.
    """
    accuracy = stats.get("totalBytesProcessedAccuracy")
    if accuracy is None:
        logging.warning("dry run response has no totalBytesProcessedAccuracy; treating the estimate as unknown")
    return accuracy


def quote_identifier(name: str) -> str:
    """GoogleSQL quoted identifiers use backslash escapes, including for backticks."""
    text(name, "identifier")
    if any(ord(c) < 32 for c in name):
        raise SoundingError("Identifiers must not contain control characters.")
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def column_costs(fqn: str, progress: Quiet | None = None) -> dict:
    """Compute outside the lock, then cache only against unchanged table metadata.

    Returns {"columns": [(path, bytes)], "receipt": ...}, the receipt covering every dry run.
    """
    with catalog.connect() as con:
        table = catalog.describe(con, fqn)
        revision = catalog.metadata_revision(con, fqn)
    if table["type"] != "TABLE":
        raise SoundingError("Column costs require a native table.")
    if table.get('metadata_level') == 'inventory':
        raise SoundingError("Load full table metadata before computing column costs.")
    cols = [c["path"] for c in table["columns"] if "." not in c["path"]]
    source = f"FROM {quote_identifier(fqn)} AS sounding_source"
    where, partition_col, warnings = "", None, []
    if table.get("require_partition_filter") and table.get("partitioning"):
        # BigQuery rejects queries on these tables without a partition filter. IS NOT NULL
        # satisfies it and prunes only the NULL partition. A real partition column then
        # adds its own bytes to every dry run, so they are measured once and subtracted.
        column = table["partitioning"].split(":", 1)[1]
        if column in PSEUDO_PARTITION_COLUMNS:
            where = f" WHERE {column} IS NOT NULL"
        else:
            partition_col = column
            where = f" WHERE sounding_source.{quote_identifier(column)} IS NOT NULL"
        warnings.append(f"This table requires a partition filter, so each dry run filters on {column} IS NOT "
                        "NULL; rows in the NULL partition, if any, are not counted.")
    progress = progress or Quiet()
    progress.add(len(cols) + (partition_col is not None and partition_col not in cols))

    def cost(col):
        result = dry_run(f"SELECT sounding_source.{quote_identifier(col)} {source}{where}")
        progress.advance()
        return col, result

    targets = cols + ([partition_col] if partition_col is not None and partition_col not in cols else [])
    try:
        with _column_pool() as pool:
            runs = list(pool.map(cost, targets))
    finally:
        progress.close()
    # The catalog stores point measurements only. A difference of upper bounds
    # does not even bound the column's scan size.
    measured = {col: r["bytes"] if r.get("estimate_status") == "estimated" else None
                for col, r in runs}
    base = measured.get(partition_col) if partition_col else 0
    out = []
    for col in cols:
        size = measured[col]
        if col != partition_col:
            size = size - base if size is not None and base is not None and size >= base else None
        out.append((col, size))
    if any(size is None for _, size in out):
        warnings.append("Unknown column costs lack a precise estimate or a consistent partition baseline. "
                        "Upper bounds are not saved as measurements.")
    with catalog.connect(write=True) as con:
        catalog.describe(con, fqn)  # Preserve the missing-table error if it disappeared.
        if catalog.metadata_revision(con, fqn) != revision:
            raise SoundingError("The catalog changed while estimating columns. Retry against the current table metadata.")
        con.execute("BEGIN")
        try:
            table_id = con.execute("SELECT table_snapshot_id FROM tables WHERE snapshot_id=? AND fqn=?",
                                   [table["snapshot_id"], fqn]).fetchone()[0]
            if out:
                con.execute("DELETE FROM column_measurements WHERE table_snapshot_id=? AND path IN (SELECT unnest(?))",
                            [table_id, cols])
                con.execute("""INSERT INTO column_measurements
                    SELECT ?, path, size FROM (SELECT unnest(?) AS path, unnest(?::BIGINT[]) AS size)
                    WHERE size IS NOT NULL""", [table_id, cols, [size for _, size in out]])
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
    return {"columns": out, "warnings": warnings,
            "receipt": combine_receipts([r.get("receipt", {}) for _, r in runs])}


def _json_value(value):
    if hasattr(value, "items"):
        return {k: _json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value


def table_sample(c, table):
    out = {"preview_rows": None, "preview_status": "not_applicable", "preview_message": None, "preview_sampled_at": None}
    if table.table_type not in ("TABLE", "SNAPSHOT"):
        return out
    try:
        rows, size = [], 2
        for row in c.list_rows(table, max_results=SAMPLE_ROWS, page_size=SAMPLE_ROWS, timeout=30, retry=None):
            value = _json_value(dict(row.items()))
            row_bytes = len(json.dumps(value).encode("utf-8")) + (2 if rows else 0)
            if size + row_bytes > SAMPLE_BYTES:
                out["preview_message"] = "Sample shortened to keep saved rows within 256 KB."
                break
            rows.append(value)
            size += row_bytes
        out.update(preview_rows=rows, preview_status="harvested", preview_sampled_at=dt.datetime.now(dt.UTC))
    except OPTIONAL_ERRORS as error:
        out["preview_status"], out["preview_message"] = metadata_failure(error)
    return out


def refresh_sample(fqn):
    """Replace a saved sample only if its table snapshot is still current."""
    with catalog.connect() as con:
        sid = catalog.describe(con, fqn)["snapshot_id"]
    c = client()
    try:
        sample = table_sample(c, c.get_table(fqn))
    finally:
        c.close()
    if not catalog.save_sample(fqn, sid, sample):
        raise SoundingError("The table was refreshed while loading its sample. Reload the table and try again.")
    with catalog.connect() as con:
        return catalog.describe(con, fqn) | {"receipt": free_api_receipt("tables.get", "tabledata.list")}


def preview(fqn: str, n: int = 5) -> dict:
    text(fqn, "table")
    integer(n, "n", 1, 50)
    with closing(client()) as c:
        table = c.get_table(fqn)
        if table.table_type not in ("TABLE", "SNAPSHOT"):
            raise SoundingError("Preview supports native tables and snapshots only, not views or external tables.")
        rows = [_json_value(dict(row.items())) for row in c.list_rows(table, max_results=n)]
    return {"rows": rows, "receipt": free_api_receipt("tables.get", "tabledata.list")}


def _recent_jobs(c, since, until, **options):
    """Keep page coverage even when a region returned no visible jobs."""
    jobs, unreachable = [], set()
    pages = c.list_jobs(min_creation_time=since, max_creation_time=until,
                        max_results=COST_REPORT_MAX_JOBS + 1, page_size=100, timeout=30, **options).pages
    for page in pages:
        unreachable.update((page._raw_page or {}).get("unreachable") or [])
        jobs.extend(page)
    return jobs[:COST_REPORT_MAX_JOBS], sorted(unreachable), len(jobs) > COST_REPORT_MAX_JOBS


def cost_report(hours: int = 24) -> dict:
    """Every job your identity ran in the job project over the window, with BigQuery's billed bytes.

    jobs.list is free. Dry runs, metadata calls and tabledata.list never create jobs, so
    a window using only those free operations lists none; opt-in workload scans appear here
    with its own statistics.query.totalBytesBilled. Billing reports remain the final word.
    """
    integer(hours, "hours", 1, COST_REPORT_MAX_HOURS)
    now = dt.datetime.now(dt.UTC)
    since = now - dt.timedelta(hours=hours)
    with closing(client()) as c:
        jobs, unreachable, truncated = _recent_jobs(c, since, now)
    rows: list[dict] = []
    for job in jobs:
        stats = job._properties.get("statistics", {})
        query = stats.get("query", {})
        billed = query.get("totalBytesBilled")
        config = job._properties.get("configuration", {}).get("query", {})
        sql = config.get("query")
        # Exact SQL + execution context, not a guessed normalized query family.
        group_key = hashlib.sha256(json.dumps([sql, config.get("defaultDataset"), config.get("useLegacySql"), job.location], sort_keys=True).encode()).hexdigest() if sql else None
        rows.append({"job_id": job.job_id, "project": job.project or c.project, "location": job.location,
                     "type": job.job_type, "state": job.state,
                     "query_key": group_key, "parent_job_id": stats.get("parentJobId"),
                     "created": _iso(job.created), "statement_type": query.get("statementType"),
                     "billed_bytes": None if billed is None else int(billed),
                     "cache_hit": query.get("cacheHit"), "slot_ms": slot_ms(stats),
                     "usd_on_demand": None if billed is None else catalog.usd(int(billed))})
    query_rows = [r for r in rows if r["type"] == "query" and not r["parent_job_id"]]
    groups: dict[str, dict] = {}
    for row in query_rows:
        key = row["query_key"] or "job:" + row["job_id"]
        group = groups.setdefault(key, {"key": key, "executions": 0, "known_billed_bytes": 0, "known_slot_ms": 0,
            "unknown_billed": 0, "unknown_slots": 0, "cache_hits": 0, "representative": row, "grouped": row["query_key"] is not None})
        group["executions"] += 1
        group["known_billed_bytes"] += row["billed_bytes"] or 0
        group["known_slot_ms"] += row["slot_ms"] or 0
        group["unknown_billed"] += row["billed_bytes"] is None
        group["unknown_slots"] += row["slot_ms"] is None
        group["cache_hits"] += bool(row["cache_hit"])
        if (row["billed_bytes"] or 0) > (group["representative"]["billed_bytes"] or 0):
            group["representative"] = row
    ranked = sorted(groups.values(), key=lambda g: -g["known_billed_bytes"])
    for group in ranked:
        group["usd_on_demand"] = catalog.usd(group["known_billed_bytes"]) if not group["unknown_billed"] else None
    unknown = [r for r in query_rows if r["billed_bytes"] is None]
    complete = not (truncated or unreachable or unknown)
    known_billed = sum(r["billed_bytes"] for r in query_rows if r["billed_bytes"] is not None)
    billed_total = known_billed if complete else None
    warnings = []
    warnings.append("Query groups match exact SQL and execution context; different literals or formatting remain separate. Missing SQL stays ungrouped. Rankings cover only scanned jobs for this identity and job project; child jobs are excluded from totals to avoid double counting scripts.")
    if truncated:
        warnings.append(f"More than {COST_REPORT_MAX_JOBS} jobs; only the newest are listed. Use a shorter window.")
    if unreachable:
        warnings.append("Usage is unknown in unreachable locations: " + ", ".join(unreachable))
    if unknown:
        warnings.append("Some query jobs have no billed bytes yet (still running or failed early); the total is unknown.")
    if any(r["type"] != "query" for r in rows):
        warnings.append("Load, copy and extract jobs are listed but not priced here.")
    if any(r["slot_ms"] for r in query_rows):
        warnings.append("Under capacity (slot) pricing, cost follows slot usage, not billed bytes.")
    return {"project": c.project, "since": since.isoformat(), "until": now.isoformat(), "hours": hours,
            "job_count": len(rows), "query_jobs": len(query_rows), "billed_bytes": billed_total,
            "complete": complete, "unreachable": unreachable, "missing_billed_jobs": len(unknown),
            "known_billed_bytes": known_billed, "known_billed_jobs": len(query_rows) - len(unknown),
            "usd_on_demand": None if billed_total is None else catalog.usd(billed_total),
            "price_basis": PRICE_BASIS, "jobs": rows, "query_groups": ranked, "truncated": truncated, "warnings": warnings,
            "source": "BigQuery jobs.list (free) for jobs your identity ran in this project. Dry runs, "
                      "metadata calls and previews never create jobs, so they never appear. Jobs billed "
                      "to other projects are not shown; your billing report is the final word."}


def table_queries(table: str, days: int = 30, *, project: str | None = None,
                  scope: str = "user", rank_by: str = "billed_bytes", limit: int = 20) -> dict:
    """Rank individual completed query jobs that report a reference to this table.

    This is a bounded free jobs.list scan, not a query or a complete lineage log.
    No SQL text or identities are returned or saved; inspect_query_job can reveal
    SQL explicitly. Job totals are not attributed to the table's share of work.
    """
    text(table, "table")
    try:
        ref = bigquery.TableReference.from_string(table)
    except ValueError as error:
        raise SoundingError("Table must be project.dataset.table.") from error
    table = str(ref)
    integer(days, "days", 1, 180)
    integer(limit, "limit", 1, 100)
    if project is not None:
        workload.identifier(project, "project")
    if scope not in ("user", "project") or rank_by not in ("billed_bytes", "slot_ms"):
        raise SoundingError("Choose user or project scope, and billed_bytes or slot_ms ranking.")
    now = dt.datetime.now(dt.UTC)
    since = now - dt.timedelta(days=days)
    with closing(client()) as c:
        project = project or c.project
        jobs, unreachable, truncated = _recent_jobs(c, since, now, project=project,
                                                    all_users=scope == "project", state_filter="done")
    rows, missing_references, scripts = [], 0, 0
    for job in jobs:
        props = job._properties
        if job.job_type != "query" or (props.get("status") or {}).get("errorResult"):
            continue
        stats = props.get("statistics") or {}
        query = stats.get("query") or {}
        if query.get("statementType") == "SCRIPT":
            scripts += 1
            continue
        refs = (query.get("referencedTables") or []) + (query.get("referencedLogicalViews") or [])
        if not refs:
            missing_references += 1
        if table not in {_ref(r) for r in refs}:
            continue
        rows.append({"job_id": job.job_id, "project": job.project, "location": job.location,
                     "created": _iso(job.created), "statement_type": query.get("statementType"),
                     "billed_bytes": _int(query.get("totalBytesBilled")),
                     "processed_bytes": _int(query.get("totalBytesProcessed")),
                     "slot_ms": slot_ms(stats),
                     "cache_hit": query.get("cacheHit"), "referenced_tables": [_ref(r) for r in refs]})
    rows.sort(key=lambda r: (r[rank_by] is not None, r[rank_by] or 0, r["created"] or ""), reverse=True)
    warnings = ["Ranks individual executions by whole-job totals, not the portion attributable to this table.",
                "Only top-level jobs with a reported table/view reference are matched. Script children and jobs in other projects are not searched; references can be incomplete."]
    if truncated:
        warnings.append(f"Only the newest {COST_REPORT_MAX_JOBS} completed jobs were scanned. Shorten the window; these are not necessarily the top jobs for the whole period.")
    if missing_references:
        warnings.append(f"{missing_references} query jobs had no visible table references and could not be matched (including possible cache hits or redacted metadata).")
    if unreachable:
        warnings.append("Google could not reach these locations: " + ", ".join(sorted(unreachable)))
    return {"table": table, "project": project, "scope": scope, "days": days,
            "since": since.isoformat(), "until": now.isoformat(), "rank_by": rank_by,
            "jobs_scanned": len(jobs), "matching_jobs": len(rows), "unreachable": unreachable,
            "jobs": rows[:limit], "truncated": truncated, "results_limited": len(rows) > limit,
            "missing_references": missing_references, "scripts_excluded": scripts,
            "warnings": warnings, "receipt": free_api_receipt("jobs.list")}


@contextmanager
def _scan_client(warnings):
    c = client()
    try:
        yield c
    finally:
        try:
            c.close()
        except (Exception, KeyboardInterrupt):
            # A transport cleanup error cannot invalidate a job or its receipt.
            warnings.append("The BigQuery client could not close cleanly. Keep the receipt for this attempt.")


def _scan_error(error):
    if isinstance(error, KeyboardInterrupt):
        return "Scan interrupted. This does not cancel a submitted job."
    return public_error(error)[0]


def query_opportunities(location: str, *, project: str | None = None, hours: int = 168,
                        scope: str = "user", rank_by: str = "billed_bytes", limit: int = 20,
                        max_bytes_billed: int = workload.DEFAULT_MAX_BYTES,
                        min_billed_bytes: int = workload.DEFAULT_MIN_BILLED_BYTES,
                        min_slot_ms: int = workload.DEFAULT_MIN_SLOT_MS,
                        allow_billed: bool = False) -> dict:
    """Preview by default; explicitly opt in to one capped metadata query and save it.

    Fixed SQL only. No job retries, business-query execution, or automatic widening
    of the time window, region, permissions or byte budget.
    """
    workload.validate(location=location, project=project, hours=hours, scope=scope, rank_by=rank_by,
                      limit=limit, max_bytes_billed=max_bytes_billed, min_billed_bytes=min_billed_bytes,
                      min_slot_ms=min_slot_ms, allow_billed=allow_billed)
    # Check the catalog before spending, and release its lock before network I/O.
    if allow_billed:
        with catalog.connect():
            pass
    warnings = []
    with _scan_client(warnings) as c:
        project = workload.identifier(project if project is not None else c.project, "project")
        until = dt.datetime.now(dt.UTC)
        since = until - dt.timedelta(hours=hours)
        sql = workload.query_sql(project, location, scope, rank_by)
        parameters = [bigquery.ScalarQueryParameter(name, kind, value) for name, kind, value in (
            ("since", "TIMESTAMP", since), ("until", "TIMESTAMP", until),
            ("min_billed_bytes", "INT64", min_billed_bytes), ("min_slot_ms", "INT64", min_slot_ms),
            ("limit", "INT64", limit))]
        config = bigquery.QueryJobConfig(
            dry_run=True, use_legacy_sql=False, use_query_cache=False,
            maximum_bytes_billed=max_bytes_billed, query_parameters=parameters,
            labels={"sounding_action": "query_opportunities"})
        try:
            preview = c.query(sql, job_config=config, location=location, job_retry=None)
            receipt = dry_run_receipt(preview)
            reported = preview.total_bytes_processed
            accuracy = _accuracy(preview._properties.get("statistics", {}).get("query", {}))
        except Exception as error:
            warnings.append("The dry-run preview failed. No execution was requested.")
            return {"status": "failed", "project": project, "job_project": c.project, "location": location,
                    "scope": scope, "since": since.isoformat(), "until": until.isoformat(),
                    "max_bytes_billed": max_bytes_billed, "receipt": None, "error": public_error(error)[0],
                    "warnings": warnings}
        estimated = reported if reported and reported > 0 and accuracy in ("PRECISE", "UPPER_BOUND") else None
        warnings.extend([
            "INFORMATION_SCHEMA scans are uncached and may be billed (10 MB minimum on demand).",
            "The byte cap limits on-demand scan charges; it is not a capacity/slot spending cap.",
            "Candidates are successful, non-cached query jobs created in this window and location; script parents and Sounding scans are excluded.",
            "Rankings use known totals, which can be incomplete. High usage and repeated queries are leads, not proof of waste or guaranteed savings.",
            "Normalized hashes group query templates, not identical results; they may change with underlying schemas or views.",
            "Dollar figures are US on-demand scan equivalents, not invoices; external services and model-training charges are not estimated.",
        ])
        if estimated is None:
            warnings.append("The dry-run estimate is unknown; zero or missing bytes do not mean execution is free. The execution byte cap still applies.")
        if not receipt["free"]:
            warnings.append("The preview response did not confirm a free dry run; execution is blocked.")
        over_budget = reported is not None and reported > max_bytes_billed
        if over_budget:
            warnings.append("The dry-run bytes exceed the cap. Shorten the window or explicitly increase the cap.")
        result = {"status": "preview", "project": project, "job_project": c.project,
                  "location": location, "scope": scope, "since": since.isoformat(),
                  "until": until.isoformat(), "hours": hours, "rank_by": rank_by, "limit": limit,
                  "thresholds": {"min_billed_bytes": min_billed_bytes, "min_slot_ms": min_slot_ms},
                  "max_bytes_billed": max_bytes_billed,
                  "max_scan_usd_on_demand": catalog.usd(max_bytes_billed),
                  "reported_bytes": reported, "estimated_bytes": estimated,
                  "estimate_status": ("upper_bound" if accuracy == "UPPER_BOUND" else "estimated") if estimated else "unknown",
                  "within_byte_cap": not over_budget if estimated is not None else None,
                  "price_basis": PRICE_BASIS, "sql": sql, "warnings": warnings, "receipt": receipt}
        if not allow_billed:
            return result
        if not receipt["free"] or over_budget:
            result["status"] = "blocked"
            return result
        def read(rows):
            opportunities = [workload.opportunity(row) for row in map(_json_value, rows)]
            count = rows[0]["total_candidates"] if rows else 0
            result.update(opportunities=opportunities, total_candidates=count, truncated=count > len(rows))
            if not rows:
                warnings.append("No candidates in this scope. Check location, identity, window and thresholds. "
                                "This does not establish zero project usage.")

        result.update(opportunities=[], total_candidates=None, truncated=False)
        _execute_once(c, config, result, read, noun="metadata", call="jobs.insert (INFORMATION_SCHEMA query)")
    try:
        return catalog.save_workload_report(result)
    except (Exception, KeyboardInterrupt):
        # A local write failure must not discard a paid result and encourage another scan.
        logging.warning("Could not confirm that the workload report was saved")
        result.update(report_id=None, saved_at=None)
        warnings.append("The scan report could not be saved locally. Keep this result and inspect the job before retrying.")
        return result


def _execute_once(c, config, report, read_rows, *, noun: str, call: str, timeout_ms: int = 60_000):
    """Submit once. Keep enough evidence to resolve a lost response without resubmission."""
    execution = bigquery.QueryJobConfig.from_api_repr(config.to_api_repr())
    assert isinstance(execution, bigquery.QueryJobConfig)
    execution.dry_run = False
    execution.maximum_bytes_billed = report["max_bytes_billed"]  # never submitted without a cap
    execution.job_timeout_ms = timeout_ms  # best effort, not a hard slot budget
    requested_id = "sounding_" + uuid.uuid4().hex
    receipt = {"call": call, "free": False,
               "requested_job_id": requested_id, "job_id": None, "job_project": c.project,
               "location": report["location"], "maximum_bytes_billed": report["max_bytes_billed"],
               "billed_bytes": None, "processed_bytes": None, "slot_ms": None,
               "usd_on_demand_equivalent": None, "state": None}
    report.update(status="failed", preview_receipt=report["receipt"], receipt=receipt)
    try:
        job = c.query(report["sql"], job_config=execution, location=report["location"],
                      job_id=requested_id, job_retry=None, retry=None)
    except (Exception, KeyboardInterrupt) as error:
        report["error"] = _scan_error(error)
        if isinstance(error, (BadRequest, Forbidden, NotFound, TooManyRequests)):
            receipt.update(submission="rejected", source="BigQuery rejected the submission.")
            report["warnings"].append(f"The {noun} job was rejected. No replacement was submitted.")
        else:
            receipt.update(submission="unknown", source="No reliable submission response.")
            report["warnings"].append("Submission is uncertain. Inspect requested_job_id in the job project "
                                      "and location before retrying. The scan may have run.")
        return

    receipt.update(submission="submitted", job_id=requested_id, source="BigQuery job statistics.")
    try:
        receipt.update(job_id=job.job_id or requested_id, job_project=job.project or c.project,
                       location=job.location or report["location"])
        read_rows(list(job.result()))
        report["status"] = "complete"
    except (Exception, KeyboardInterrupt) as error:
        report["error"] = _scan_error(error)
        report["warnings"].append("The scan did not return a complete result. Inspect the job ID for status and "
                                  "billing. No replacement job was submitted.")

    # result() can populate final statistics even when reading or converting rows failed.
    stats = job._properties.get("statistics") or {}
    if not isinstance(stats, dict):
        stats = {}
        report["warnings"].append("BigQuery returned unreadable job statistics.")
    query = stats.get("query") or {}
    try:
        receipt["state"] = job.state
    except (AttributeError, TypeError):
        report["warnings"].append("BigQuery returned an unreadable job state.")
    for key, read in (("billed_bytes", lambda: _int(query.get("totalBytesBilled"))),
                      ("processed_bytes", lambda: _int(query.get("totalBytesProcessed"))),
                      ("slot_ms", lambda: slot_ms(stats))):
        try:
            receipt[key] = read()
        except (ValueError, TypeError, AttributeError, OverflowError):
            report["warnings"].append(f"BigQuery returned an unreadable {key} statistic.")
    receipt["usd_on_demand_equivalent"] = catalog.usd(receipt["billed_bytes"])


def compare_queries(old_sql: str, new_sql: str, key: list[str], *, location: str | None = None,
                    tolerance: float = compare.FLOAT_TOLERANCE, totals: bool = True,
                    max_bytes_billed: int = compare.DEFAULT_MAX_BYTES, allow_billed: bool = False) -> dict:
    """How the results of two SELECTs differ, as counts and totals. Row values are never returned.

    By default everything is a free dry run, which already shows column changes and scan
    sizes. With allow_billed, one aggregate query runs under maximumBytesBilled. Only a
    statement BigQuery itself classifies as a SELECT is ever executed.
    """
    for sql, name in ((old_sql, "old_sql"), (new_sql, "new_sql")):
        text(sql, name, MAX_SQL_LENGTH)
    if location is not None:
        workload.identifier(location, "location")
    if not isinstance(key, list) or any(not isinstance(k, str) for k in key):
        raise SoundingError("key must be a list of column names.")
    if type(tolerance) not in (int, float) or not 0 <= tolerance < 1:
        raise SoundingError("tolerance must be a number from 0 up to, but not including, 1.")
    integer(max_bytes_billed, "max_bytes_billed", compare.MIN_BYTES, compare.MAX_BYTES)
    if type(totals) is not bool or type(allow_billed) is not bool:
        raise SoundingError("totals and allow_billed must be true or false.")
    warnings: list[str] = []
    config = bigquery.QueryJobConfig(dry_run=True, use_legacy_sql=False, use_query_cache=False,
                                     labels={"sounding_action": "compare_queries"})

    def plan_query(c, sql, name):
        try:
            job = c.query(sql, job_config=config, location=location, job_retry=None)
        except BadRequest as error:
            # The caller wrote this SQL, so BigQuery's message and line number tell them nothing private.
            # Positions in the combined query would point at SQL they never saw.
            reason = (error.errors or [{}])[0].get("message") or "Check its SQL."
            hint = ("Give every column a name, and put nothing after a final semicolon."
                    if name == "combined" else str(reason)[:500])
            raise SoundingError(f"BigQuery rejected the {name} query. {hint}") from error
        if job.statement_type != "SELECT":
            raise SoundingError(f"The {name} query must be a single SELECT, not {job.statement_type or 'unknown SQL'}.")
        return job

    with _scan_client(warnings) as c:
        old, new = plan_query(c, old_sql, "old"), plan_query(c, new_sql, "new")
        plan = compare.plan(old.schema or (), new.schema or (), key)
        sql = compare.comparison_sql(old_sql, new_sql, plan, float(tolerance), totals, quote_identifier)
        both = plan_query(c, sql, "combined")
        runs = {"old": old, "new": new, "comparison": both}
        estimates = {name: _estimate(job) for name, job in runs.items()}
        receipt = combine_receipts([e["receipt"] for e in estimates.values()])
        reported = both.total_bytes_processed
        result = {"status": "preview", "key": [k.name for k in plan.keys], "schema": compare.schema_changes(plan),
                  "scans": {name: e["bytes"] for name, e in estimates.items()},
                  "usd_on_demand_range": estimates["comparison"]["usd_on_demand_range"], "price_basis": PRICE_BASIS,
                  "location": both.location or location, "job_project": c.project,
                  "max_bytes_billed": max_bytes_billed, "max_scan_usd_on_demand": catalog.usd(max_bytes_billed),
                  "tolerance": tolerance, "sql": sql, "warnings": warnings, "receipt": receipt}
        warnings.append("The byte cap limits on-demand scan charges; it is not a capacity/slot spending cap.")
        if estimates["comparison"]["bytes"] is None:
            warnings.append("The scan estimate is unknown; zero or missing bytes do not mean execution is free. "
                            "The byte cap still applies.")
        stats = [job._properties.get("statistics", {}).get("query", {}) for job in runs.values()]
        if any(q.get("referencedRoutines") for q in stats):
            warnings.append("A query calls a function or model. The byte cap does not limit what a remote function "
                            "or model charges.")
        blocked = []
        if any(q.get("externalServiceCosts") for q in stats):
            blocked.append("A query uses a separately billed external service, which the byte cap cannot limit.")
        if not receipt["free"]:
            blocked.append("The preview did not confirm a free dry run.")
        if reported is not None and reported > max_bytes_billed:
            blocked.append("The estimated scan exceeds the cap. Filter both queries the same way, or raise the cap.")
        warnings.extend(blocked)
        if not allow_billed or blocked:
            result["status"] = "blocked" if allow_billed else "preview"
            return _json_value(result | {"markdown": compare.markdown(result)})
        warnings.append("Queries that use the current time, random values or an unordered LIMIT can differ on every run.")

        def read(rows):
            result.update(compare.summarize(plan, dict(rows[0].items()), float(tolerance)))

        result["verdict"] = None
        _execute_once(c, config, result, read, noun="comparison", call="jobs.insert (result comparison)",
                      timeout_ms=300_000)
    return _json_value(result | {"markdown": compare.markdown(result)})


def inspect_query_job(job_id: str, location: str, *, project: str | None = None,
                      include_sql: bool = False) -> dict:
    """Free jobs.get point lookup; report evidence without executing the query."""
    text(job_id, "job_id", 1024)
    workload.identifier(location, "location")
    if project is not None:
        workload.identifier(project, "project")
    if type(include_sql) is not bool:
        raise SoundingError("include_sql must be true or false.")
    with closing(client()) as c:
        job = c.get_job(job_id, project=project or c.project, location=location)
    if job.job_type != "query":
        raise SoundingError("The requested job is not a query job.")
    props = job._properties
    stats = props.get("statistics", {})
    query = stats.get("query", {})
    insights = query.get("performanceInsights") or {}
    findings = []
    for insight in insights.get("stagePerformanceStandaloneInsights", []):
        for api_key, signal in (("slotContention", "slot_contention"),
                                ("insufficientShuffleQuota", "insufficient_shuffle"),
                                ("highCardinalityJoins", "high_cardinality_join"),
                                ("partitionSkew", "partition_skew")):
            if insight.get(api_key):
                findings.append({"signal": signal, "stage_id": insight.get("stageId"),
                                 "evidence": insight[api_key], "next_step": workload.SIGNALS[signal]})
    stages = query.get("queryPlan", [])
    for stage in stages:
        spilled = _int(stage.get("shuffleOutputBytesSpilled"))
        read, written = _int(stage.get("recordsRead")), _int(stage.get("recordsWritten"))
        if spilled and spilled > 0:
            findings.append({"signal": "shuffle_spill", "stage_id": stage.get("id"),
                             "bytes": spilled, "next_step": workload.SIGNALS["insufficient_shuffle"]})
        if read and written is not None and written > 10 * read:
            findings.append({"signal": "row_expansion", "stage_id": stage.get("id"),
                             "ratio": written / read,
                             "next_step": "Check joins and UNNEST operations for unintended row multiplication; expansion can also be intentional."})
    sql = props.get("configuration", {}).get("query", {}).get("query")
    return {"project": job.project, "location": job.location, "job_id": job.job_id,
            "state": job.state, "statement_type": query.get("statementType"),
            "error_reason": (props.get("status", {}).get("errorResult") or {}).get("reason"),
            "created": _iso(job.created), "started": _iso(job.started), "ended": _iso(job.ended),
            "billed_bytes": _int(query.get("totalBytesBilled")),
            "processed_bytes": _int(query.get("totalBytesProcessed")),
            "slot_ms": slot_ms(stats), "cache_hit": query.get("cacheHit"),
            "labels": props.get("configuration", {}).get("labels", {}),
            "referenced_tables": [_ref(r) for r in query.get("referencedTables", [])],
            "performance_insights": insights, "findings": findings,
            "stages": [{k: stage[k] for k in ("id", "name", "recordsRead", "recordsWritten", "slotMs",
                "shuffleOutputBytes", "shuffleOutputBytesSpilled", "waitRatioAvg", "computeRatioAvg") if k in stage}
                for stage in stages[:100]], "stages_truncated": len(stages) > 100,
            "sql": sql[:MAX_SQL_LENGTH] if include_sql and sql is not None else None,
            "sql_truncated": bool(include_sql and sql and len(sql) > MAX_SQL_LENGTH),
            "warnings": ["Missing stages or insights do not establish that a query is efficient; row-level security can hide execution statistics.",
                         "Inspect SQL and table metadata before applying a recommendation. Labels may identify a dbt model or owner."],
            "receipt": free_api_receipt("jobs.get")}

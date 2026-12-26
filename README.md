# Sounding

Sailors took a sounding to measure the water's depth before going in. Sounding does the same
for BigQuery: it shows what data exists, how big and fresh it is, how tables are shaped, and
what a query may cost, all without running a paid query. An optional workload scan
also identifies costly query patterns worth investigating, and an optional comparison shows
how a changed query's results differ, each under an explicit byte cap.

It harvests metadata into a local DuckDB catalog using only BigQuery's free calls. People
read the catalog from the CLI and agents read it over MCP.

## The cost ladder

Sounding answers each question from the cheapest source that can.

| Source | What you get | Cost |
| --- | --- | --- |
| Local catalog | Everything already harvested, plus snapshot history | $0, no BigQuery call |
| REST `tables.list` / `tables.get` | Schema (nested), descriptions, row and byte counts, last modified, partitioning, clustering, view SQL, plus everything else in the [table resource](https://docs.cloud.google.com/bigquery/docs/reference/rest/v2/tables) (see below) | $0 (API quota) |
| REST `datasets.get` | Location, description, labels, default expirations, storage billing model, time-travel window | $0 (API quota) |
| REST `routines.list` / `routines.get` | Functions and procedures: type, language, signature, return type, description, body | $0 (API quota) |
| REST `models.list` / `models.get` | Model type, features, labels, timestamps and remote model settings | $0 (API quota) |
| REST `rowAccessPolicies.list` | Policy names and filter predicates, without IAM membership lists | $0 (API quota) |
| Recommender `recommendations.list` / `insights.list` | Partition/cluster suggestions and table workload insights; cached by project/location for 24 hours | $0 ([read quotas](https://cloud.google.com/recommender/pricing)) |
| `tabledata.list` | Sample rows (tables only, not views) | $0 |
| Dry run | Estimated bytes, reported referenced tables, and estimate limitations | $0 |
| REST `jobs.list` / `jobs.get` | Cost receipts and individual query execution details (`cost-report`, `inspect-job`) | $0 (API quota) |
| INFORMATION_SCHEMA | Regional job history grouped into optimization candidates (`query-opportunities`) | **Opt-in only**, byte-capped; 10 MB minimum on demand, capacity queries consume slots, never cached. The metadata harvester does not use it. |
| Your two SELECTs | How the results of an old and a new query differ (`compare`) | **Opt-in only**, byte-capped; the default is a free dry run that shows column changes and scan sizes |
| Sampled profiles | `TABLESAMPLE` + `APPROX_*` | Billed: **not used yet** (planned as opt-in, capped, approved) |

Two free tricks come from dry runs:
- **Per-column cost:** a dry run of `SELECT col FROM t` gives the bytes that column scans.
- **View lineage:** a dry run of a view lists the base tables it reads.

Dry runs themselves are free; a zero-byte or incomplete dry run does **not** prove
the eventual query would be free. Sounding reports unknown estimates as `null`,
including scripts, dynamic SQL, zero/missing bytes, unknown/lower-bound estimates,
and referenced routines. It never falls back to executing SQL. A SELECT that reports
0 bytes is explained rather than priced: it may read nothing, or it may read external
or row-level-secured tables a dry run can't cost. If BigQuery's response ever lacks the
estimate-accuracy field, every estimate turns unknown and says why. SQL that queries
INFORMATION_SCHEMA is dry-run like any other SQL; the harvester itself never queries it.

Prices cover scan costs at the **US on-demand list rate of $6.25/TiB**, before the
monthly free tier and discounts; they do not cover other services or regional rates.
They include MB rounding and the 10 MB minimum per referenced table. Multiple-table
queries return a price range because dry runs do not expose per-table billable bytes;
an upper-bound byte estimate produces only an upper price bound. If the table list
may be incomplete, there is no price quote. Estimates are not spending caps.

Google documents [free dry runs and their limitations](https://docs.cloud.google.com/bigquery/docs/running-queries#dry_run),
[script dry-run limitations](https://docs.cloud.google.com/bigquery/docs/multi-statement-queries#dry-run_a_multi-statement_query),
[free previews](https://docs.cloud.google.com/bigquery/docs/best-practices-costs#avoid_running_queries_to_explore_table_data),
[the restriction on previewing logical views](https://docs.cloud.google.com/bigquery/docs/views-intro#logical_views_limitations),
and [on-demand pricing](https://cloud.google.com/bigquery/pricing#on_demand_pricing).

## Use

```bash
uv sync
gcloud auth application-default login         # once
export SOUNDING_JOB_PROJECT=<your-project>    # optional; dry runs are attributed here, never billed

uv run sounding harvest bigquery-public-data.thelook_ecommerce bigquery-public-data.noaa_gsod
uv run sounding show order                    # search the catalog
uv run sounding describe bigquery-public-data.thelook_ecommerce.orders
uv run sounding export thelook > tables.jsonl # every matching table, one line of JSON each
uv run sounding column-costs bigquery-public-data.thelook_ecommerce.order_items
uv run sounding estimate 'SELECT * FROM `bigquery-public-data.stackoverflow.posts_questions`'
uv run sounding preview bigquery-public-data.thelook_ecommerce.orders
uv run sounding cost-report --hours 24        # what this identity was billed, with evidence
uv run sounding compare old.sql new.sql --key order_id   # how two results differ; free preview
```

The catalog lives at `~/.sounding/catalog.duckdb`. Set `SOUNDING_CATALOG` to put it elsewhere.

Harvest crawls up to 4 datasets at once, each fetching up to 16 tables or routines
at once, and column costs run up to 16 dry runs at once. In a terminal both show a
progress bar on stderr; its total grows as list calls reveal how many tables there
are. Piped output gets plain per-dataset lines.

Tables that require a partition filter get one in every column-cost dry run
(`WHERE <partition column> IS NOT NULL`), and the partition column's own bytes are
subtracted from each other column, so the costs stay per column. Rows in the NULL
partition, if any, are not counted, and the command says so. Each batch shares
one client. Only precise measurements are saved. Upper bounds, missing
estimates, an imprecise baseline or a negative difference leave the affected
`scan_bytes` unknown. Recomputing costs replaces earlier measurements.

Each dataset publishes its metadata snapshot in one transaction. Optional row samples, when requested, are attached afterward so metadata is browseable sooner. A table or routine deleted between the list call and its get call is skipped
with a log line. A failed dataset
crawl leaves its previous snapshot current; the other datasets in the same command
still finish and stay committed, and the command then exits with the first error. Dataset aliases are normalized to `project.dataset`. Snapshot IDs
are unique and allocated during the write transaction. Timestamps are stored as
absolute instants and returned in UTC with an explicit offset.

All Sounding processes coordinate short catalog operations through a `.lock`
sidecar file. Harvests and column-cost calculations release the catalog before
network calls, so UI and MCP reads can continue during those calls. Operations may
wait up to 10 seconds for another local operation, then return a retryable error.
Keep the catalog on a local filesystem; external DuckDB programs do not participate
in this coordination and must close their connections before Sounding opens it.

### Export for other programs

`sounding export [q] [--project P] [--dataset D]` prints every table of the latest snapshots
as JSON Lines, one table per line, so another program can read a harvest without opening the
catalog file. It makes no BigQuery call.

```bash
uv run sounding export > tables.jsonl                      # everything harvested
uv run sounding export hr.pay_lines                        # tables whose project.dataset.table contains this
uv run sounding export --project my-project --dataset my-project.analytics
```

- Each line is the table as `sounding describe` reports it: name, type, rows, bytes, created
  and modified times, partitioning, storage, keys, notes, and its columns with their types,
  dotted paths and scan bytes.
- `harvested_at` is when the snapshot was read from BigQuery, so a reader can tell how old
  the numbers are. `sounding describe` reports it too.
- Sample rows and recommendations are left out. Sample rows are data, not metadata; read
  them with `sounding describe` or `sounding preview`.
- `q` matches a literal substring of the full table name. `sounding show` also
  searches column paths and descriptions. Both use case-insensitive matching.
- The export pins the selected table snapshot IDs, names and harvest times at
  the start. A concurrent dataset refresh cannot replace tables between pages.
  Explicit schema loads and cost calculations within a pinned snapshot can
  still change values before that page is read.
- Sounding reads 200 tables at a time in name order and releases the catalog
  lock before formatting and printing. The emitted line count goes to stderr.
  If a pinned snapshot is missing, the command fails. Discard the partial output.
- A number BigQuery did not report is `null`, never 0.

### Cost receipts

Free BigQuery actions return a `receipt` showing the evidence that they cost nothing, and
`sounding cost-report` shows the jobs this identity ran in the job project, with what was billed.
Opt-in workload scans and comparisons return their actual job ID, billed bytes and slot time instead.

- **Dry runs** (estimate, cost guard, column costs): the receipt copies three fields
  from BigQuery's own response. `dry_run_confirmed` is `configuration.dryRun`,
  `billed_bytes` is `statistics.query.totalBytesBilled` (0), and `job_id` is null
  because no job is created. If any of them says otherwise, `free` is false and the
  estimate carries a warning.
- **Metadata calls and previews** (harvest, `tabledata.list`): these are not jobs, and
  BigQuery returns no billing fields for them. Their receipt names the calls made and
  points to [Google's list of free operations](https://cloud.google.com/bigquery/pricing#free).
- **`sounding cost-report`** lists the jobs this identity ran in the job project over
  a window: 24 hours by default, up to the 180 days BigQuery keeps. It uses the free
  `jobs.list` call and shows each job's billed bytes and list price.
  - Check `complete` before using window totals. Unreachable locations, more
    than 1,000 jobs or missing query billing data make `billed_bytes` and
    `usd_on_demand` null. `known_billed_bytes` is the subtotal for
    `known_billed_jobs`. Inspect `unreachable`, `truncated` and
    `missing_billed_jobs` for gaps. A complete empty window still reports zero.
  - Metadata, previews and dry runs create no jobs. Opt-in workload scans and
    comparisons create jobs and appear in this report.
  - A query run by any other tool in that project appears with its own billed bytes.
  - It does not show jobs billed to other projects or by other identities, and it
    prices at list rate, so your Cloud Billing report remains the final word.

### Compare two versions of a query

A changed query can run without error and still be wrong. `sounding compare` says how its
result differs from the old one: rows added, lost or repeated, values changed in each column,
and how each numeric total moved. The summary is Markdown, ready for a pull request.

```bash
git show main:orders.sql > old.sql
uv run sounding compare old.sql orders.sql --key order_id                   # free: columns and scan sizes
uv run sounding compare old.sql orders.sql --key order_id --allow-billed --max-bytes-billed 5GB
```

```text
### ⚠️ Results differ

| | Old | New | Change |
| --- | ---: | ---: | ---: |
| Rows | 200 | 207 | +7 |
| Keys | 200 | 200 | 0 |

Key: `order_id`. Of 193 keys compared value by value, 0 changed.

- 7 keys have more rows than before. A join may be repeating rows.
```

- **Nothing runs by default.** The preview is three free dry runs. `--allow-billed` runs one
  aggregate query under a byte cap: 1 GiB unless you set `--max-bytes-billed`, 1 TiB at most.
  Only a statement BigQuery itself classifies as a `SELECT` can run.
- **The key** names the columns that identify one row. Separate several with commas. Where a key
  repeats, its rows are counted but not compared value by value. If nothing else differs, the
  verdict is `inconclusive`, never `same`.
- **No row values are printed**, only counts and totals. A total over very few rows, or a change
  in one, can still reveal a value. `--no-totals` leaves totals out.
- **`FLOAT64` values** within a relative 1e-9 count as equal, because reordering a sum moves the
  last digits. `--tolerance` changes that. Arrays, structs and JSON are compared as text, so
  element order matters.
- **`--json`** prints every field, including the SQL that ran. Blocked and failed comparisons
  exit with code 2.

What it cannot tell you:

- Queries that use the current time, random values or an unordered `LIMIT` differ on every run.
- It compares one query at a time. If a change edits two linked tables, each comparison still
  reads the tables as they are now.
- The byte cap limits on-demand scan charges. It does not limit slots, or what a remote function
  or model charges. A query whose dry run reports a separately billed service is refused.

To try it on made-up data, write out the [synthetic shop](examples/synthetic_shop/shop.py). It
holds ten pairs of queries, most with a planted fault such as a join that repeats rows. The rows
are inside the queries, so BigQuery bills 0 bytes:

```bash
uv run python examples/synthetic_shop/shop.py /tmp/shop
uv run sounding compare /tmp/shop/fanout/old.sql /tmp/shop/fanout/new.sql --key order_id --allow-billed
```

### Find queries worth optimizing

`query-opportunities` is available through the CLI and MCP. It scans job metadata,
groups repeated executions by BigQuery's normalized query hash, and ranks the
groups by **total billed bytes** or **total slot time**. This catches a smaller query
run thousands of times as well as a single large query. Each candidate includes up
to three representative job IDs and evidence-based investigation suggestions.

```bash
# Free preview: shows the fixed metadata SQL, scope, estimate and cap.
uv run sounding query-opportunities --location US --hours 168

# Execute one capped metadata scan and save its report locally.
uv run sounding query-opportunities --location US --hours 168 --allow-billed

# Project-wide scope; slot-time ranking is useful for capacity workloads.
uv run sounding query-opportunities --location EU --project my-project \
  --scope project --rank-by slot_ms --allow-billed

# List saved attempts locally, then reopen the latest or pass a report_id.
uv run sounding query-reports --project my-project --location EU --scope project
uv run sounding query-report

# Free inspection of a representative job; SQL text is explicitly opt-in.
uv run sounding inspect-job JOB_ID --location US --include-sql
```

The default scope is the current identity's jobs in `SOUNDING_JOB_PROJECT` (or the
credentials' default project). `--project` selects the project whose history is
read; the monitoring query itself still runs in the job project. Project scope
requires `bigquery.jobs.listAll`, commonly granted by `roles/bigquery.resourceViewer`,
and execution requires `bigquery.jobs.create` in the job project. Location is
required: `US`, `EU` and individual regions are distinct scopes.

Scans preview first and execute only with `--allow-billed`. The default
`--max-bytes-billed` is **104857600 (100 MiB)**, with an allowed range of 10 MiB to
1 GiB. BigQuery enforces it on execution; a preview over the cap is blocked.
Unknown dry-run estimates stay unknown and still require explicit opt-in and the
execution cap. The cap limits on-demand scan bytes, **not capacity charges**. A
60-second best-effort job timeout is also requested. Sounding does not submit a
replacement job after execution failure or widen the cap automatically.

Candidates qualify when a group's known total reaches `--min-billed-bytes`
(default 1 GiB), `--min-slot-ms` (default 60000 slot milliseconds), or has a BigQuery
resource/performance warning. The default is the top 20 groups (`--limit`, maximum
100), over seven days (`--hours`, maximum 4320). Grouping happens before the limit;
`total_candidates` and `truncated` describe the result cutoff.

The report flags resource warnings, slot contention, insufficient shuffle capacity,
high-cardinality joins and partition skew. `inspect-job` adds stage-level shuffle
spill, large row expansion, labels (including dbt attribution when present), and
referenced tables. Use the harvested schemas and free dry runs to evaluate possible
rewrites. These are investigation leads, not proof that a query is wasteful or a
promise of savings. Slot contention may call for workload scheduling or capacity
changes rather than a SQL rewrite.

Only successful, completed, non-cached query jobs created in the window count.
Script parents are excluded to avoid counting their children twice, and monitoring
jobs are excluded by label. Jobs without a normalized hash stay separate. Missing
metrics remain `null`; `known_*` totals are partial when corresponding
`missing_*_jobs` counts are positive. Dollar figures are **US on-demand scan
equivalents**, not capacity charges or invoices; model training is left unpriced.
An empty result does not establish zero usage: check scope, region and thresholds.

Reports are stored in the local catalog with their scope, timestamps and receipts;
`query-report` never refreshes them. The latest report can belong to a different
project or region, so use its `report_id` for an exact lookup. Business SQL and user
emails are not selected or persisted by the scan. `inspect-job --include-sql` prints
SQL without saving it; SQL and labels may contain sensitive values. A failed scan
returns `status: failed` with available billing evidence; a blocked scan returns
`status: blocked`. The CLI exits with code 2 for either, retaining the JSON response.

For attempted execution, `receipt.submission` distinguishes `submitted`,
`rejected` and `unknown`. The client allocates `requested_job_id` before its one
submission. If the response is lost, look up that ID with `inspect-job` using the
receipt's job project and location before retrying. A confirmed job retains its
`job_id` and available statistics even if reading or converting results fails.
Ctrl-C during submission or result retrieval returns the available receipt.
Interrupting Sounding does not cancel a job that BigQuery has accepted.
Failed attempts can appear in saved reports alongside successful scans. Check
`status` before using the results. A failed preview submits no execution.

`query-reports` returns 20 summaries per page, newest first. Use `next_offset`
with `--offset`. The browser's **Cost report → Browse saved reports** shows the
same local history and opens receipts, warnings, findings and sample job IDs.

The design draws on Google's [BigQuery observability guidance](https://github.com/google/skills/tree/main/skills/cloud/bigquery-observability)
and [optimization guidance](https://github.com/google/skills/tree/main/skills/cloud/bigquery-optimization),
and the recurring-query and materialization-candidate reports in
[dbt-bigquery-monitoring](https://github.com/bqbooster/dbt-bigquery-monitoring).
Sounding uses these patterns directly without requiring a dbt deployment or billing
export. See Google's [JOBS schema](https://docs.cloud.google.com/bigquery/docs/information-schema-jobs)
for scope, permissions, hash behavior and metric limitations.

### What a harvest keeps

Each `tables.get` response retains its metadata, including the original schema.
Transport identifiers such as etags and self-links are omitted; view SQL is stored
separately. Schema paths are also flattened for search. New harvests preserve field
defaults, precision/scale, maximum length, collation, rounding, range element types
and other field metadata; older snapshots need a refresh to populate these details.
These fields are also pulled out for search, `describe` and the UI, at no extra BigQuery cost:

- **Declared keys:** primary and foreign keys. BigQuery does not enforce them, so they
  are join hints, not proof.
- **Partition guidance:** whether a partition filter is required, partition expiry,
  partition count and integer-range bounds. Schema columns are marked with their
  partition role, clustering order and declared key roles; ingestion-time pseudo
  columns are explained separately.
- **Storage:** active and long-term bytes, logical and physical, and time-travel bytes.
- **Governance and lifecycle:** labels, column policy tags, expiry time, the encryption
  key, and the source table of a snapshot or clone.
- **External and materialized tables:** the external source settings, and a
  materialized view's query, refresh settings and status.

A missing field is stored as unknown (`null`), never as zero or false. `describe`
adds plain-language `notes` for things to know before querying, such as a required
partition filter or policy-tagged columns.

Each harvest also calls `datasets.get` once and harvests the dataset's routines. The
dataset's `access` list (who can read it, by email) is never stored. If routines
can't be listed, the tables are still saved and the dataset shows `routines_status: denied`.

```bash
uv run sounding dataset bigquery-public-data.persistent_udfs   # settings and routine signatures
uv run sounding routines bignumber                             # search functions and procedures
uv run sounding routine bigquery-public-data.persistent_udfs.bignumber_add
```

### Inventory, filters and resumable project imports

For a smaller catalog, import inventory first and load full table metadata only when needed:

```bash
sounding harvest --project tenant-one --project tenant-two --inventory-only \
  --exclude-dataset 'stage*' --exclude-dataset '*_scratch' --project-concurrency 2
sounding load-metadata tenant-one.analytics.events
# Continue the same import after interruption (repeat its targets and options):
sounding harvest --project tenant-one --project tenant-two --inventory-only \
  --exclude-dataset 'stage*' --exclude-dataset '*_scratch' --project-concurrency 2 --resume
```

Inventory stores table/view identity, type, size, row count and timestamps. It uses
small `tables.get` responses because `tables.list` does not supply all storage statistics.
It does not request or retain schemas or view SQL, and skips routines, models,
row policies, recommendations and samples. Missing values remain unknown. The table
page's **Load full table metadata** button (CLI `load-metadata`, MCP
`load_table_metadata`, HTTP `POST /api/load-metadata`) explicitly fetches its schema,
view SQL and row policies. Local searches never fetch missing schemas. The
`inventory_tables` count includes all name-only entries in the selected scope,
even for an empty search result. A later inventory refresh creates a new inventory
snapshot; earlier full snapshots remain in history.

`--include-dataset` and `--exclude-dataset` accept repeatable, case-sensitive glob
patterns matched against either the dataset name or `project.dataset`. Exclusions win.
Hidden datasets are excluded unless `--include-hidden` is supplied, including explicit
selections and unqualified names in direct `harvest` commands. Direct harvest
prints exclusions and partial-coverage warnings to stderr. Tracked imports record
the filters and exclusions in their saved progress. When BigQuery resolves a project
number to a project ID, tracked imports match both names and save one snapshot.
Resolving an explicit numeric target can require an extra `datasets.get` call.
Filters do not
delete previously imported data. Full metadata remains the default; inventory mode
cannot be combined with `--include-preview-rows`.

Project imports and refreshes save their most recent checkpoint next to the catalog
in `.refresh.json`. `--resume` requires the same targets, filters and import mode;
completed dataset imports and completed project discovery are skipped. Failed,
partial and interrupted datasets are retried, with up to three attempts for temporary
service/quota errors. Resume continues that run's saved discovery; start a new run to
discover datasets added since then. A crash between publishing a dataset and saving
its checkpoint can cause that dataset to be imported again. New runs replace the last
checkpoint, but do not remove catalog history.

Resume preserves the import ID and starts a new `started_at` timestamp for the
attempt. Stopped attempts report `complete`, `partial`, `failed` or `interrupted`;
only `pending` and `running` are active. Failures are checkpointed while the refresh
still owns its lock. Saved dataset identities and discovery ownership are
validated before any Google call. An inconsistent checkpoint is left in place
for diagnosis and requires a new refresh. The browser identifies the saved scope
and labels a sampling-enabled attempt **Resume with row samples**.
Rejected requests report `submission_error` separately from the saved import's
status, keeping its original targets available for resume.

`--project-concurrency` accepts 1–4 (default 1). Each active project retains the existing
limits of four concurrent datasets and sixteen table requests per dataset, so higher
project concurrency increases total API load. The Refresh metadata page exposes these
options and **Resume last import**; MCP `refresh_metadata` and HTTP `POST /api/refresh`
accept `inventory_only`, `include_datasets`, `exclude_datasets`, `include_hidden`,
`project_concurrency` and `resume`. Saved progress is available after a server restart.

See [column storage benchmarks](docs/column-storage-validation.md) for measured savings
and tradeoffs on a copied catalog.

### Catalog upgrades

This version uses catalog schema 7. Schema 2–6 catalogs are upgraded in place
the first time any Sounding command opens them. Schema 3 adds richer metadata;
schema 4 adds saved workload reports; schema 5 adds models, row policies, recommendation caches and optional samples. Schema 6 stores each distinct table schema once in `schemas`, referenced by `tables.schema_hash`, instead of repeating it in each table's resource JSON. Schema 7 shares flattened column definitions and assigns each table snapshot an integer ID. Sparse column-cost measurements use `(table_snapshot_id, path)` keys; shared definitions use `(column_schema_id, path)`, both enforced by primary keys. Existing snapshots are preserved, and older
metadata fields stay unknown until the next harvest. Each migration runs in one
transaction, so a failed step rolls back without changing its starting schema.

Schema deduplication hashes exactly the schema value using SHA-256 over canonical
JSON (sorted object keys and compact separators). Column/array order and every field
attribute are preserved. The migration processes bounded batches in one transaction;
no snapshot history, column attributes, cost estimates or preview rows are lost. Repeated flattened definitions are stored once; the `columns` view reconstructs their historical associations. Readers
reconstruct schemas transparently, so CLI, MCP and HTTP/UI output is unchanged.
This reduces duplicate logical storage and prevents new copies on subsequent harvests.

DuckDB can retain allocated disk blocks after the migration, so the file might not
immediately shrink. A fresh database copy made with `COPY FROM DATABASE` reclaims
space; `VACUUM` does not. See [DuckDB's compaction guidance](https://duckdb.org/docs/2.0/operations_manual/footprint_of_duckdb/reclaiming_space).
Use a scratch copy for validation, close other catalog users before replacing a file,
and preserve the original until the copied catalog has been verified. Deduplication
does not prune history or remove other metadata.

Schema 1 catalogs (Sounding before 0.1.0) can't be converted reliably (timezone-less
timestamps, alias-keyed snapshots). The first time Sounding opens one, it renames it
next to itself (for example `catalog.v1-20261105T082205.duckdb`), starts an empty
catalog at the same path, and prints a notice. Re-run `sounding harvest` for your
datasets. Nothing is deleted. A catalog from a *newer* Sounding is refused and left
untouched. Every connection checks the version under the file lock, including
connections from a running UI or MCP process after a catalog upgrade.

### Catalog UI

```bash
uv run sounding ui --open      # http://127.0.0.1:8765, localhost only
```

The UI opens to a **project → dataset → table** browser over your saved local catalog.
No sign-in is needed to browse. Choose a project or dataset in the sidebar to scope the
table list and search; **All projects** searches everything. Project pages list their
datasets, and dataset pages show saved settings, labels, freshness and routine signatures.
Empty datasets remain visible, and identically named datasets in different projects stay
separate. **Reload catalog** reloads the local catalog after a CLI harvest; it does not contact
Google or sync data. Project and dataset pages have bookmarkable URLs.

The datastore already keys snapshots by the full `project.dataset` identity and stores
dataset settings separately from tables. The browser groups those latest snapshots by
project, so existing catalogs work immediately without another harvest or a migration.
Enter a project ID under **Open a Google Cloud project** and choose **Open & import** to discover and import its datasets immediately. The catalog updates as metadata is saved; empty projects discovered this way are remembered too. Uses existing credentials, with no sign-in flow.

Search matches table names, column paths, and table and field descriptions.
Results include excerpts and matching paths. Open a result with Enter or in a
new tab. **Jump to first match** focuses the matching schema row. Back and
Forward restore the scope, search text and position in the results. On narrow
screens, **Projects & datasets** opens the tree and **Back to results** returns
to the list. Pick a table to see its size, freshness, full-scan cost, and nested schema,
plus notes, labels, declared keys, storage, and which columns have policy tags.
Missing sizes are counted separately from known bytes. Saved views expose their
definition and a **Copy SQL** action.
The menu separates **Catalog**, **Cost report**, **Refresh metadata**, and **Docs & API**.
Documentation includes CLI commands, MCP setup/tools and the internal local HTTP API.
The Cost report tab lists jobs run in the job project over a chosen window, with their billed bytes.
Table pages provide these free actions, with receipts:
- **Column costs:** one dry run per column, drawn as bars.
- **Preview:** 10 rows via `tabledata.list`.
- **Cost guard** starts with an editable example, including a predicate for a
  required partition filter. SQL drafts, selection and job-history filters stay
  in this tab's memory per table across catalog updates. They are never added
  to browser history or local storage. Reloading the web page clears them.
- **Top queries:** choose 1–180 days (default **30**), a job project, user/project
  visibility, and rank individual query jobs by billed bytes or slot time. Load
  history explicitly; **Show SQL & details** uses `jobs.get` and never saves SQL.

Browsing project, dataset, search and table pages never calls BigQuery. Live actions
use existing Google credentials; the UI does not sign in or change credentials.

#### Refresh datasets or whole projects

Select one or more projects or datasets under **Refresh metadata**, or start from a
project/dataset page. Whole-project refresh paginates `datasets.list`, discovering
accessible non-hidden datasets, including new ones. Overlapping selections are
deduplicated. Dataset snapshots publish independently; failures keep the previous
snapshot and other datasets continue. Previously saved datasets no longer visible
in a project are retained, not treated as deleted. Unreachable locations and access
failures are reported. No query jobs are created.

The progress display shows completed datasets and discovered metadata items; item
totals grow during discovery. It stays visible across tabs and browser reloads.
Status is checkpointed beside the catalog and survives server restarts. Once a local
worker finishes, status reads also follow newer imports from the CLI or another server.
A saved active import with no lock owner is reported as interrupted and can be resumed.
A catalog-wide refresh lock prevents
overlapping refresh jobs, while catalog reads remain available. The original
`harvest` command retains its existing behavior. Metadata refresh does not recompute
column dry-run estimates, which belong to their original snapshots.

Models and row-access policies are included in refresh. Dataset pages list models with a detail view; table pages show policy names and expandable filters. Models require `bigquery.models.list` / `bigquery.models.getMetadata`; policies require `bigquery.rowAccessPolicies.list`. Missing permission or an unavailable API is reported as unknown coverage, not “zero models/policies.” Successful metadata is saved and the overall refresh is marked partial.

Partition/cluster recommendations and StatsInsight metadata appear on project, dataset and table pages. Their project/location responses are cached for 24 hours (failed attempts too, to conserve quota). Failed refreshes retain the last good response and mark it stale. Reads require Recommender viewer permissions such as `roles/recommender.bigqueryPartitionClusterViewer` and an enabled Recommender API; Sounding does not enable APIs or apply suggestions. `sounding model project.dataset.model` and `sounding recommendations project` read this saved metadata, as do MCP `describe_model` and `project_recommendations`.

Row samples are **not included by default**. To opt in:

```sh
uv run sounding harvest my-project.analytics --include-preview-rows
uv run sounding refresh --project my-project --include-preview-rows
```

**Warning: including preview rows can add a material delay**, and saves actual data locally. Both commands print this warning before starting. One measurement on seven public tables took 0.64 seconds for `tables.get` versus 19.86 seconds for their sample reads (70 rows, about 21 KB); this is illustrative, not a general timing guarantee. Up to 10 rows / 256 KiB of serialized JSON are saved per native table or snapshot using free `tabledata.list`, with no SQL fallback. The storage cap does not bound network response size. Samples have arbitrary ordering and a saved timestamp; denied reads are explicit. A metadata-only refresh does not copy samples into its new snapshot. Older snapshots can still contain previously saved data. The table UI's **Load 10 rows / Refresh sample** explicitly reads and saves one table's sample on demand.

```bash
uv run sounding refresh my-project.analytics other-project.sales
uv run sounding refresh --project my-project --project other-project
uv run sounding harvest --project my-project --project other-project
uv run sounding browse
uv run sounding show orders --dataset my-project.analytics
uv run sounding table-queries my-project.analytics.orders --days 30 --project job-project
```

`harvest --project` uses the same project discovery and progress flow as `refresh`.
Both commands accept comma-separated names, repeatable `--dataset` / `--project` flags,
and repeatable `--datasets-file` / `--projects-file` inputs. Files may be JSON arrays
of strings or text lists separated by commas/whitespace with `#` comments.

```sh
sounding harvest project-a.sales --project project-b,project-c \
  --dataset project-d.events,project-e.logs \
  --projects-file projects.txt --datasets-file datasets.json
```

The Cost report also ranks the top 20 exact-SQL groups or individual runs by billed
bytes, slot time or execution count. Identical SQL combines across parameter values;
different SQL literals or formatting remain separate. Default dataset, dialect and
location are part of the grouping key. Missing SQL stays ungrouped, missing metrics
are explicit, and script children are excluded from totals to avoid double counting.
Rankings cover at most the newest 1,000 jobs for the current identity in the configured
job project. **Show query** reads SQL on demand through free `jobs.get`; it does not
execute or persist it. Scan list-price estimates are not billing invoices.

Repeat `--project` for multiple projects; explicit datasets can be included and are deduplicated.
`refresh` and project-level `harvest` print final JSON to stdout and terminal progress to stderr; partial or
failed refreshes exit with code 2. A request accepts up to 25 projects and 1000
explicit datasets; whole projects can discover more datasets.

Table query history uses free `jobs.list` and scans at most the **newest 1000
completed top-level jobs** in the selected job project. It matches reported table
or logical-view references, excludes failed jobs and script parents, and does not
search script child jobs. Missing references, redacted metadata, other job projects,
unreachable regions and truncation can leave gaps. Project-wide full metadata
requires `bigquery.jobs.listAll`; ordinary job-list access can yield redacted jobs.
Results are individual executions, with whole-job metrics rather than costs
attributable to this table. Empty results do not prove no usage; inspect warnings.
Unlike the opt-in workload scan, this does not query INFORMATION_SCHEMA or group
by normalized SQL hashes. See [Google's jobs.list reference](https://docs.cloud.google.com/bigquery/docs/reference/rest/v2/jobs/list).

The UI validates Host and Origin, rejects cross-site requests, and requires a random
per-server token on API requests. All BigQuery actions are JSON-only POSTs,
including preview. Search pages contain at most 100 tables, with a bounded sample
and total count of matched column paths; **Load more** retrieves the next page.
Search treats `%`, `_`, and backslashes literally. Table responses and actions are
discarded when the selection changes, and catalog text is escaped before display.

### Agents (MCP)

```json
{ "mcpServers": { "sounding": { "command": "uv", "args": ["run", "--directory", "/path/to/sounding", "sounding", "mcp"] } } }
```

| Tool | Calls BigQuery? |
| --- | --- |
| `browse_catalog`, `search_catalog`, `describe_table`, `describe_dataset`, `search_routines`, `describe_routine`, `describe_model`, `project_recommendations` | Never |
| `refresh_metadata` | Starts a background metadata-only refresh of `datasets` and/or `projects` |
| `refresh_status` | Never; polls the current/latest refresh for this catalog, including saved checkpoints |
| `table_query_history` | Free `jobs.list`; defaults to 30 days and current-identity scope |
| `preview_rows`, `estimate_query_cost`, `cost_report` | Yes, free calls only; each result carries a receipt or job list |
| `inspect_query_job` | Yes, free `jobs.get`; SQL is opt-in |
| `query_opportunities` | Free preview by default; `allow_billed=true` executes one byte-capped metadata query |
| `compare_query_results` | Free preview by default; `allow_billed=true` runs one byte-capped comparison of the two SELECTs and returns counts and totals, never rows |
| `query_opportunity_report`, `list_query_opportunity_reports` | Never. Read the latest or an exact ID, or list saved attempts by project, location and scope |
| `load_table_metadata` | Free schema and policy reads, without sample data |
| `saved_preview_rows` | Never. Returns saved data only when explicitly requested |

`search_catalog(q="", limit=50, offset=0)` returns `{items, next_offset, inventory_tables}`. Pass
`next_offset` as `offset` to continue. Limits are 1–100 tables and 20 matching paths
per table; `matched_column_count` retains the full count. Search descriptions are
excerpts; `describe_table` returns the full schema and descriptions. Paging reflects
the latest catalog at each request, so a concurrent harvest can change page contents.
Optional `project` and `dataset` parameters scope search by exact identity.
`search_routines` pages the same way and returns 1000-character body excerpts.
Its `coverage` map counts the latest datasets by routine status, including
`harvested`, `denied`, `not_requested` and `unknown`, even when there are no matches.
The CLI `routines` command prints coverage gaps to stderr.
`describe_routine` returns the whole body, and `describe_dataset` lists signatures only.

**MCP compatibility change.** `describe_table` and `load_table_metadata` omit
`preview_rows` even if a sample was saved. They report `preview_status`,
`preview_sampled_at` and `preview_row_count`. Use `saved_preview_rows(table, n=5)`
for 1–10 local rows. `rows` is null when no sample is available. CLI `describe`
still includes saved rows. MCP boolean flags, including `allow_billed` and
`include_sql`, require JSON booleans. Strings and numbers are rejected.

`preview_rows` returns `{rows, receipt}`, accepts 1–50 rows and rejects views/external tables without querying
them. Tool failures use MCP protocol errors, with credential and filesystem details
removed. For estimates, agents must inspect `estimate_status`, `warnings`,
`usd_on_demand_range`, and `referenced_tables_complete`, rather than interpreting
unknown values as zero.

## What the first run showed (2026-11-04)

- Five public datasets (thelook_ecommerce, google_analytics_sample, stackoverflow,
  github_repos, noaa_gsod) came to 499 tables and 126k column paths. The harvest took
  **23 s wall time with 5.7 s of CPU**, almost all of it network wait.
- A row-at-a-time DuckDB `executemany` first took 133 s. Bulk Arrow inserts fixed it.
- After dozens of dry runs, the job project listed no jobs.
- Example costs: one `github_repos.commits` aggregate is a 97 GB dry run (about $0.55 on
  demand), and a `SELECT *` on `stackoverflow.posts_questions` is 40 GB.

**Why Python:** the harvester is I/O-bound. Google ships a first-party Python BigQuery client,
and the Python MCP SDK is the reference implementation.

## Roadmap

1. ✅ Free-only harvester and catalog-backed MCP server
2. Snapshot diffs: row-count growth, schema drift, late tables
3. Table families: collapse date shards (`ga_sessions_*`, `gsod*`)
4. Join inference from column name, type and value overlap
5. ✅ Catalog UI (`sounding ui`) with project and dataset overviews, scoped search, column costs, preview and a dry-run cost guard
6. Opt-in billed profiling behind a byte cap and approval, with results cached in the catalog
7. ✅ Keep table metadata, dataset settings, routines, BigQuery ML models, row-access policies and cached partition/cluster recommendations
8. ✅ Opt-in query opportunity scans, a saved-report browser and free job inspection. Workload trends are planned.
9. ✅ Opt-in comparison of two versions of a query, as counts and totals

## Stability

Sounding follows [semantic versioning](https://semver.org). While the version is 0.x,
any minor release may break things, and its release notes say so when it does. From
1.0.0, these are the public interface, and breaking any of them needs a major version:

- **CLI:** command names, flags, and the JSON that commands print. New fields may be
  added to that JSON at any time, so parse it by key rather than by position.
- **MCP tools:** tool names, their inputs, and their result shapes, with the same
  allowance for added fields.
- **The catalog file:** every 1.x release opens and upgrades every 1.x catalog in place.
  Query it through Sounding; its table layout is not part of the interface.
- **The cost contract:** Sounding uses free calls by default. Only two operations can be
  billed, each on explicit opt-in and under a byte cap: the fixed workload monitoring SQL, and
  `compare`, which runs the two SELECTs you give it. Everywhere else, user-supplied SQL remains
  dry-run only. Results carry cost evidence, and unknown cost remains unknown, never zero.

- **`sounding.source`:** the function names, arguments and record keys described under
  [From Python](#from-python), with the same allowance for added keys.

**The other Python modules are internal.** `sounding.bq`, `sounding.catalog`, `sounding.ui`,
`sounding.mcp_server` and the rest may change in any release, including patch releases,
without notice. Use the CLI, the MCP server or `sounding.source` instead.

## From Python

`sounding.source` is for a program that keeps its own store and wants Sounding's BigQuery
reads without the local catalog. Its calls are free (`tables.get` and `jobs.list`), return
plain dictionaries, and never open the catalog file. You pass your own client and close it.

```python
import datetime as dt
from google.cloud import bigquery
from sounding import source

client = bigquery.Client(project="my-job-project")
until = dt.datetime.now(dt.UTC)

found = source.table("my-project.features.shift_inputs", client=client)
found["table"]["base_table"]          # set for a snapshot or clone
[c["path"] for c in found["columns"]]  # nested fields by dotted path

for page in source.job_pages("my-job-project", until - dt.timedelta(days=1), until, client=client):
    for job in page["jobs"]:
        job["job_id"], job["referenced_tables"], job["destination_table"]
```

- **`table(fqn, *, client)`** returns `{"table", "columns", "receipt"}`. The table row has the
  same fields `sounding describe` reports, and `table["resource"]` keeps the rest of the
  REST response.
- **`job_pages(project, since, until, *, client, all_users=True, include_sql=False)`** yields
  every query job the project created in the window, one page of `jobs.list` at a time.
  Each job carries its project, location and ID, its parent job, times, state, statement
  type, error reason, cache hit, processed and billed bytes, slot time, the tables it
  reported reading, and its destination. `destination_temporary` is true when the
  destination is BigQuery's hidden results dataset.
  - A script is followed by its child jobs in the same page. Sum bytes over parents or
    over children, not both.
  - Jobs in every state are returned, including running and failed ones. Cache hits and
    failed jobs often report no tables.
  - SQL text is returned only with `include_sql=True`. Error messages and user emails are
    never returned.
  - `all_users=True` needs `bigquery.jobs.listAll` on the project.
  - `jobs.list` has no normalized query hash. That hash exists only in
    `INFORMATION_SCHEMA`, which `query-opportunities` reads under a byte cap.
  - If a call fails part-way the generator raises. Record a window as done only after
    the last page.

## Development

```bash
uv run pytest
```

The suite is offline and fails on unmocked BigQuery calls. Install Node.js 24+ for
the JavaScript security, pagination and stale-response tests (run by pytest;
skipped with an explicit reason if Node is missing). CI runs the Node suite once
in the Python 3.14 job and the Python tests on both 3.14 and 3.15. Tests also
cover process/thread locks, rollback, Arrow field mapping, legacy catalogs,
UTC round trips, price minimums, HTTP security, and MCP over stdio.

Comparison tests execute the generated SQL in DuckDB against the synthetic shop, whose answer
key comes from the faults it planted. `uv run scripts/validate_compare.py` checks the same
answer key on real BigQuery. It needs credentials, and the queries read no tables.

Chromium regressions run in CI on Python 3.14. They use a temporary catalog,
a loopback server and simulated Google responses. To run them locally, install
the optional browser group and Chromium shell first.

```bash
uv run --locked --group browser python -m playwright install --only-shell chromium
uv run --locked --group browser pytest -q tests/test_browser.py
```

The [state machine map](docs/state-machines.md) records runtime lifecycles, transition
owners, recovery rules, and the regression tests protecting them. Start there when
changing refresh coordination, asynchronous UI actions, or delayed catalog writes.
The [Elephant–Goldfish review](docs/egm-review.md) records the independent findings,
resolutions, and verification evidence for these changes.

The GitHub Actions workflows are locked: `.github/workflows/actions.lock` records the
exact commit of every action, and CI fails if a workflow uses one it doesn't record or
a tag has moved. After changing a workflow, relock with `gh actions-lock` (a GitHub CLI
extension: `gh extension install github/gh-actions-lock`) and lint with
`uvx zizmor .github/`. Keep comments off `uses:` lines; relocking drops them.
Dependabot proposes Actions and `uv.lock` updates weekly, each at least 7 days old;
patch and minor updates merge themselves once the required checks pass.

## License

MIT. See [LICENSE](LICENSE).

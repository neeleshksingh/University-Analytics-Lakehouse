# Design decisions

Each entry records a decision, why it was made, and what it costs. They are grouped by layer.

---

## Source system

### 1. Synthetic data with behavioural profiles and a fixed seed

**Decision:** Generate a fictional university instead of using any real data. Each student has a hidden profile (for example "consistent" or "at risk") that drives attendance, marks and payment behaviour. The generator uses a fixed random seed (42).
**Why:** Real student data is private. Profiles make the data behave realistically (correlated attendance, scores and dropouts) instead of being uniform noise. A fixed seed makes every run reproducible, so a wrong number can be regenerated and debugged, and tests are stable.
**Trade-off:** The patterns are only as realistic as the profiles. Edge cases the generator never produces (for example deleted students) must be covered by unit tests instead.

### 2. Seed mode plus delta mode

**Decision:** `seed` loads about four years of history (to 30 Sep 2026); `delta` simulates one day at a time (inserts, updates, soft deletes), stamping every change with that day's `updated_at`.
**Why:** Incremental loading and SCD2 can only be tested if the source actually changes between runs. Delta mode creates those changes.

### 3. Schema defined once in SQLAlchemy

**Decision:** Tables are defined in Python (`src/source_db/schema.py`), and SQLAlchemy generates the DDL.
**Why:** The same definition creates the schema in PostgreSQL and SQL Server/Azure SQL, which differ in details (`BOOLEAN` vs `BIT`, identity syntax, timestamp types). `create_schema` runs in one transaction, so a failure never leaves a half-built database.

### 4. Surrogate keys, business keys and soft deletes

**Decision:** Tables join on integer surrogate keys (`student_id`); human identifiers (`roll_no`) are unique business keys. Rows are never hard-deleted: deleting sets `is_deleted = true` and updates `updated_at`. Every table has an index on `updated_at`.
**Why:** Business keys can change (a corrected roll number would otherwise mean updating millions of child rows), and integers join faster than strings. Soft deletes matter because a watermark query can only see rows that still exist: a hard delete would be invisible to the pipeline. The `updated_at` index keeps each incremental query proportional to what changed, not to table size.

### 5. Bulk loading with COPY and streaming

**Decision:** The seed streams rows into PostgreSQL with `COPY` instead of row-by-row inserts, without building the full dataset in memory.
**Why:** About 4 million attendance rows load in roughly a minute, using under 300 MB of memory.

---

## Ingestion

### 6. Watermark-based incremental extract, driven by a control table

**Decision:** `etl.ingestion_control` stores each table's load type (full or incremental), primary key, watermark column and last watermark. For each run the extract fixes an **upper bound** first (the current max `updated_at`), copies rows in `(lower bound, upper bound]`, and only then saves the upper bound as the new watermark. A failed table keeps its old watermark, and the extract exits non-zero.
**Why:** Fixing the upper bound before copying means rows that change during the copy fall into the next run, so every row lands in exactly one batch. Moving the watermark only after success means a crash causes a re-copy, never a loss.
**Alternative considered:** Change data capture (as in my banking CDC project). CDC also sees hard deletes, but needs Debezium/Kafka. Watermarks are simpler, standard in Azure Data Factory, and sufficient here because the source uses soft deletes.

### 7. A one-day watermark lookback

**Decision:** The lower bound is `last_watermark − 1 day`, not `last_watermark`.
**Why:** A transaction that commits late can carry an `updated_at` older than the saved watermark and would otherwise never be extracted.
**Trade-off:** Each run re-reads about a day of rows. This is safe because Silver deduplicates and `MERGE` only applies newer versions, and quarantine is merged rather than appended. Rows committed more than a day late are still missed.

### 8. Landing layout and append-only Bronze

**Decision:** The extract writes Parquet to `landing/<table>/ingest_date=…/batch_id=…/`. Bronze appends every batch with lineage columns (`_batch_id`, `_source_file`, `_ingested_at`) and skips batches it has already loaded.
**Why:** Bronze is the raw, replayable record of what arrived. Tracking loaded batches makes re-runs idempotent where it matters: running the pipeline twice never duplicates data in Silver or Gold. Bronze is append-only, so it keeps the rows re-read by the one-day lookback as raw history.

---

## Silver

### 9. Deduplicate, then MERGE only newer versions

**Decision:** Silver keeps the latest row per primary key (with a deterministic tie-breaker), then upserts with `MERGE … WHEN MATCHED AND s.updated_at > t.updated_at`.
**Why:** At-least-once delivery means duplicates and replays will happen. The `updated_at` guard stops an old or replayed batch from overwriting newer data.

### 10. Data quality: quarantine bad rows, stop on bad batches

**Decision:** Row-level rules (`warn` / `reject`) send failing rows to an `ops` quarantine table with the rule name; quarantine is merged on (table, key, rule) so re-reads don't duplicate it. Critical batch checks (null keys, duplicate keys, a full-load table shrinking below 50% of its previous size) are logged and then **stop the load before `MERGE`**. A referential check rejects attendance for students not registered in that class. All results go to `dq_results`.
**Why:** One bad row shouldn't block a batch, but a structurally broken batch must never reach Silver. Logging before raising keeps an audit trail even for failed runs.
**Known gap:** Attendance that arrives more than a day before its registration stays quarantined; re-checking quarantined rows on later runs is a planned improvement.

---

## Gold

### 11. Star schema with an SCD Type 2 student dimension

**Decision:** `dim_student` keeps history for tracked attributes (program, status, city, state, and deletion), with `valid_from` / `valid_to` / `is_current` and a surrogate key. A student's first version starts at 1900-01-01. Facts attach the version valid **at the event time** (a point-in-time join).
**Why:** Reports about past terms must reflect the student's program and status at that time, not today's. Starting first versions at 1900 ensures early facts (for example an invoice issued minutes before the student record) still find a version.

### 12. Deletion is a tracked attribute, not a closed row

**Decision:** When a student is soft-deleted, Gold creates a new current version with `is_deleted = true`; re-activation creates another version. Marts expose `student_is_deleted`.
**Why:** Closing the row (the first approach) left later payments with no version to join to, and deleted students vanished from the marts, including money they still owed. Tracking deletion as an attribute keeps every fact joinable and keeps the history.
**Migration:** The column was added in place (`ALTER TABLE … ADD COLUMNS`), and the row hash only includes deletion when true, so existing history did not change.

### 13. Marts are computed "as of the data", not as of today

**Decision:** One shared as-of date, the latest date across attendance and payments (events dated when they happen), drives both term completion in the eligibility mart and days overdue in the fee aging mart.
**Why:** Results must depend only on the data, so the same data gives the same answer on any day. Payments continue during term breaks, so finished terms are correctly marked complete. Exam results are excluded because they are dated by the exam's end date, which can be in the future.

### 14. The invoice status is the system of record for "paid"

**Decision:** Fee aging excludes invoices whose source status is `paid` or `cancelled`, and computes outstanding amounts from successful payments for the rest.
**Why:** A payment row that fails data quality is a quality issue to report, not proof that money is still owed. Before this rule, about 449 paid invoices (₹1.14 crore) appeared as outstanding.
**Known gap:** Partly paid invoices whose payment rows were quarantined can still look too high; flagging them is planned.

---

## Platform

### 15. One codebase for local, Databricks Free Edition and Azure

**Decision:** All reads and writes go through `src/lakehouse/storage.py`, which maps a (layer, table) pair to a local Delta path or a Unity Catalog table, based on `LAKEHOUSE_TARGET` and `UC_CATALOG`.
**Why:** Code is developed and tested locally, then runs unchanged on Databricks. The move to Azure needed only a catalog parameter, and row counts were reconciled across environments.

### 16. Azure: Terraform, managed identities, least privilege

**Decision:** All infrastructure is defined in Terraform. Services authenticate with managed identities, and each identity gets the narrowest role on the narrowest scope (for example Data Factory can read Key Vault secrets but not manage them). Unity Catalog reaches ADLS through an access connector registered as a storage credential.
**Why:** No keys or passwords exist in code, configuration or Git. Everything can be created and destroyed on demand, which also keeps cost near zero.
**Dev-only shortcuts, with the production alternative:**

| In this project | In production |
| --- | --- |
| Data Factory has Contributor on the Databricks workspace | A Databricks service principal with only Can Manage Run on the job |
| Key Vault purge protection off (fast teardown) | Purge protection on |
| Secure cluster connectivity off (avoids an always-on NAT gateway) | On, with VNet injection |
| Local Terraform state | Remote state in Azure Storage with locking |
| Source Postgres on a laptop, files uploaded to landing | Azure Database for PostgreSQL with ADF incremental copy |

### 17. Orchestration: Data Factory triggers a Databricks job

**Decision:** A Databricks job runs bronze → silver → gold as three serverless tasks from one parameterised notebook. The job is defined in a Databricks Asset Bundle (`databricks.yml`), while Terraform keeps the platform. A Data Factory pipeline triggers it on a daily schedule: a Web activity looks up the job ID by name through the Jobs API, a check fails the run unless exactly one job matches, and a Job activity runs it (managed identity throughout, one retry). ADF is connected to the repo via Git integration, and Terraform ignores that one setting (`lifecycle { ignore_changes }`) to avoid drift.
**Why:** ADF is the standard Azure orchestrator; Databricks does the transformation. The GitHub authorisation step has to happen in the browser, so the Git setting is owned by the portal. The daily schedule is currently paused to save credit, so the pipeline runs on demand.
**Why a bundle, not Terraform, for the job:** The bundle deploys the job and the code it runs as one unit. Before, the job ran a workspace folder that had to be pulled by hand, and Azure twice ran outdated code. The bundle also keeps its own state in the workspace, so it adds nothing to the local Terraform state, and it avoids configuring Terraform's Databricks provider from a workspace created in the same apply.
**Why look up the job by name:** ADF is in Git mode, so publishing from `adf/` overwrites the live factory, and a Terraform-set global parameter would be wiped. A name lookup at run time needs no syncing: a redeployed or recreated job is found automatically.
**Trade-off:** The job name `uni-medallion` is now a contract between the bundle and ADF, and renaming it breaks the pipeline, which then fails with a clear error. Creating a Databricks service principal for ADF with only Can Manage Run would still need Terraform.

### 18. Continuous integration

**Decision:** GitHub Actions runs on every push: unit tests (Python 3.11, Java 17), Terraform `fmt` and `validate`, an offline check of `databricks.yml` against the bundle schema plus a parse check of the ADF JSON, and an end-to-end run against a Postgres service at `--scale 0.1`, run twice, failing if any Gold or quarantine count changes on the second run.
**Why:** The double run turns idempotency from a claim into a test. CI also caught a timezone dependency in the tests that only appeared on GitHub's UTC runners.

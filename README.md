# StreamVault

**A config-driven, real-time data-sharing platform for custody banking**, built to regulatory standards. One codebase drives 100+ per-client data pipelines from a single Snowflake control table — adding a pipeline is a config insert, never a code change.

> **Status:** reference architecture / portfolio build. All pipeline data in this repo (client IDs, account numbers, instrument identifiers, monetary amounts) is synthetic. Nothing here connects to a real bank, client, or custodian.

---

## Table of contents

- [The core problems StreamVault solves](#the-core-problems-streamvault-solves)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Repository layout](#repository-layout)
- [Config-driven pipelines](#config-driven-pipelines)
- [Getting started](#getting-started)
- [Adding a new pipeline](#adding-a-new-pipeline)
- [Worked example: two sample flows](#worked-example-two-sample-flows)
- [Known limitations](#known-limitations)

---

## The core problems StreamVault solves

### 1. Onboarding a new data pipeline used to mean writing new code

At a bank with 100+ data flows, every new client feed traditionally means weeks of engineering: new consumers, new validation logic, new tables, new deployments. StreamVault makes a pipeline **a row in a config table** — topics, schemas, business keys, validation rules, and sharing targets are all metadata, held in two Snowflake tables: [`CONFIG.PIPELINE_CONFIG`](config/ddl/pipeline_config.sql) (one row per pipeline) and [`CONFIG.PIPELINE_SCHEMA_CONFIG`](config/ddl/pipeline_schema_config.sql) (one row per field per pipeline). [`dag_generator.py`](snowflake/dag-generator/dag_generator.py) reads those two tables and Jinja2-renders every downstream artifact — Avro schemas, Bronze/Silver/Gold DDL, stored procedures, the Snowflake task DAG, the secured view, the private listing, and all three Kafka Connect connector configs. Nothing in the Java, Python, or SQL layer ever hardcodes a business field name; adding pipeline #101 is a config insert plus a generator run — see [Adding a new pipeline](#adding-a-new-pipeline).

### 2. Bad data reaching clients is a reputational event

In custody banking, a client seeing duplicated positions or missing records in their portfolio view is not a bug — it's a trust incident with regulatory consequences. Every pipeline's `SP_DQ_GATE_<id>` stored procedure ([`procs.sql.j2`](snowflake/templates/procs.sql.j2)) is a circuit breaker that runs three checks before Silver data is allowed anywhere near the client-facing Gold table:

- **`RECON_CHECK`** — the batch's `MONITOR.BATCH_MANIFEST.STATUS` must be `BALANCED` (source = valid + reject = expected count)
- **`DUPLICATE_CHECK`** — no business key may appear twice within the same batch (would make the Gold `MERGE` non-deterministic)
- **`VOLUME_CHECK`** — per-client record counts vs. a trailing baseline, catching a client's data going silently missing or anomalously spiking (batch pipelines only — see [Config-driven pipelines](#config-driven-pipelines))

Any failure raises an exception and writes a row to `MONITOR.DQ_ISSUE_REGISTER`; the task DAG's `AFTER`-chained `GOLD_MERGE_TASK` simply never fires, because its predecessor failed. The client-facing secured view keeps serving the **last known-good Gold state** — fail-safe, never fail-open.

### 3. "Did we lose a record?" must be provable, not assumed

Every record carries a permanent identity — `(source_partition, source_offset)` — from the moment the [Preprocessor](preprocessor/) reads it off the source topic ([`PipelineRecordProcessor.java`](preprocessor/src/main/java/com/bank/streamvault/preprocessor/topology/PipelineRecordProcessor.java)), through Bronze's idempotent `NOT EXISTS` dedup check on that same pair ([`procs.sql.j2`](snowflake/templates/procs.sql.j2)). Reconciliation isn't just count-matching: the [Topic Monitor](topic-monitor/)'s [`ReconciliationService`](topic-monitor/src/main/java/com/bank/streamvault/monitor/recon/ReconciliationService.java) first checks `source = valid + reject = expected_count` (`BALANCED`), and if a batch times out unbalanced, [`OffsetCoverageAnalyzer`](topic-monitor/src/main/java/com/bank/streamvault/monitor/recon/OffsetCoverageAnalyzer.java) diffs the actual source/valid/reject offset sets and pinpoints the **exact missing offset ranges** for targeted replay via [`scripts/replay_batch.sh`](scripts/replay_batch.sh). Kafka Streams `exactly_once_v2` plus idempotent warehouse loads make loss and duplication structurally impossible, not just unlikely.

### 4. PII and compliance can't be bolted on later

[`PIIFilter.java`](preprocessor/src/main/java/com/bank/streamvault/preprocessor/processor/PIIFilter.java) nulls every field flagged `is_pii=TRUE` in-stream, before a record is ever produced to the valid topic — PII never reaches Bronze, Silver, Gold, or the secured view. Field-level metadata (including that PII flag) is governed in AWS DataZone, the catalog of record, and synced nightly into the operational cache the Preprocessor actually reads ([`datazone-sync/sync.py`](datazone-sync/sync.py)) — schema changes require stewardship approval upstream, not a code review. Every rejected record is traceable and queryable via the Athena reject table ([`athena_reject.sql.j2`](snowflake/templates/athena_reject.sql.j2)), and Critical Data Elements (`is_cde=TRUE`) are column-masked in the secured view ([`secured_view.sql.j2`](snowflake/templates/secured_view.sql.j2)) — this is built for BCBS 239 examination, not retrofitted for it.

### 5. Schema drift from source systems breaks pipelines at 2am

When a source team adds a column without telling anyone, [`SchemaEvolutionHandler.java`](preprocessor/src/main/java/com/bank/streamvault/preprocessor/processor/SchemaEvolutionHandler.java) nulls the unknown field and raises an alert — it runs *before* validation, so a not-yet-catalogued field can never itself trigger a spurious rejection. Downstream never breaks; the surprise becomes a ticket, not an outage.

### 6. Client data distribution is usually an afterthought

Data isn't just processed — it's productized. Every pipeline's Gold table is exposed through a [`SECURE VIEW`](snowflake/templates/secured_view.sql.j2) with a row-access policy (`GOVERNANCE.CLIENT_ROW_POLICY`) so a client only ever sees their own `CLIENT_ID` rows, then distributed via a **private Snowflake Listing** ([`listing.sql.j2`](snowflake/templates/listing.sql.j2)) scoped to exactly one consumer account, with `SUB_DATABASE` auto-fulfillment refreshing every 10 minutes — never the public Marketplace. Each client sees only their data, always in a consistent state, refreshed automatically without a data-sharing job to babysit.

### 7. One noisy pipeline shouldn't starve the ones that matter

A sudden data influx on one flow — a source system replay, a market-open burst — traditionally steals compute from every other pipeline sharing the infrastructure. StreamVault groups pipelines by `pipeline_group` (tier), and each group gets its **own Kafka Streams application, its own Kubernetes Deployment, and — for platinum — its own dedicated node pool**: [`deployment-platinum.yaml`](preprocessor/k8s/deployment-platinum.yaml) pins platinum's pods to `nodeSelector: streamvault.io/pipeline-tier: platinum` with pod anti-affinity spreading replicas across hosts, fully isolated from the `standard-a`/`standard-b` Deployments. A burst on a standard pipeline can never delay a platinum client's SLA — the blast radius of any surge is contained to its own tier.

---

## Architecture

```mermaid
flowchart LR
    S3[("S3 landing\n(Avro + manifest.json)")] -->|Kafka Connect\nS3 Source| MSK
    S3 -->|"manifest.json PUT"| Lambda[manifest_watcher.py]
    Lambda -->|control topic| MSK[("MSK\nsource topics")]

    MSK --> PP["Preprocessor\n(Kafka Streams, per pipeline_group)"]
    PP -->|valid| ValidTopic[("valid topic")]
    PP -->|reject| RejectTopic[("reject topic")]
    PP -->|poison/DLQ| DLQ[("DLQ topic")]

    ValidTopic -->|Snowflake Sink Connector| Bronze[(BRONZE landing)]
    RejectTopic -->|S3 Sink Connector| RejectS3[("S3 rejects\nParquet")] --> Athena[[Athena]]

    Bronze --> BronzeStream

    subgraph DAG["Snowflake Task DAG (serverless, per pipeline)"]
        direction LR
        BronzeStream(("BRONZE Stream\nappend-only CDC")) -->|"WHEN\nSTREAM_HAS_DATA"| RootTask["ROOT_TASK\n(1 MINUTE / daily cron)\nCALL SP_BRONZE_TO_SILVER"]
        RootTask -->|writes| Silver[(SILVER)]
        Silver -->|AFTER ROOT_TASK| DqGateTask{"DQ_GATE_TASK\nCALL SP_DQ_GATE\nRECON / DUPLICATE / VOLUME"}
        DqGateTask -->|pass| GoldMergeTask["GOLD_MERGE_TASK\nAFTER DQ_GATE_TASK\nCALL SP_SILVER_TO_GOLD"]
    end

    DqGateTask -->|"fail: RAISE\n(chain halts)"| DQIssue[(MONITOR.DQ_ISSUE_REGISTER)]
    GoldMergeTask --> Gold[(GOLD current-state)]

    Gold --> SecuredView[["SECURED view\n(row policy + CDE masking)"]]
    SecuredView --> Share[Share] --> Listing[["Private Listing\n(per client account)"]]

    MSK -.header counts.-> TopicMonitor["Topic Monitor\n(reconciliation)"]
    TopicMonitor -.BALANCED/MISSING.-> DqGateTask
```

**Provisioning:** everything downstream of the two config tables is Jinja2-rendered per pipeline by [`dag_generator.py`](snowflake/dag-generator/dag_generator.py). Add a pipeline by inserting config rows and re-running the generator; zero code changes.

## Tech stack

| Layer | Technology |
|---|---|
| Ingestion trigger | AWS Lambda (manifest watcher) |
| Message bus | AWS MSK (Kafka), mTLS |
| Schema registry | Confluent Schema Registry, Avro, `BACKWARD_TRANSITIVE` |
| Stream processing | Java 17, Spring Boot 3.2.5, Kafka Streams 3.7.0, `exactly_once_v2` |
| Data catalog | AWS DataZone (governed master) + AWS Glue (Athena integration) |
| Warehouse | Snowflake (Bronze → Silver → Gold → Secured View → Listing) |
| Reject path | MSK reject topic → S3 Sink Connector → Parquet → Athena |
| Monitoring/reconciliation | Java 17, Spring Boot (Topic Monitor, header-only counting) |
| Provisioning | Python 3.11, Jinja2, `snowflake-connector-python` |
| Orchestration | Snowflake Tasks (serverless), no external scheduler |
| Deployment | EKS (Kubernetes), one Deployment per `pipeline_group` |

## Repository layout

```
config/                  Snowflake CONFIG schema DDL + seed data (the source of truth)
  ddl/                    PIPELINE_CONFIG, PIPELINE_SCHEMA_CONFIG table definitions
  seed/                   Example pipeline rows (6 pipelines across 5 business areas)

preprocessor/             Java 17 / Spring Boot / Kafka Streams app
  src/main/java/.../      topology, validation, PII filtering, retry/DLQ, caching
  k8s/                     one Deployment per pipeline_group (platinum / standard-a / standard-b)

topic-monitor/            Java 17 / Spring Boot reconciliation app
  src/main/java/.../      header-only counting, offset-coverage, BATCH_MANIFEST status

snowflake/
  templates/               Jinja2 templates: bronze/silver/gold/procs/tasks/secured_view/listing/...
  dag-generator/            dag_generator.py — renders every artifact per pipeline
  governance/                masking + row-access policies
  monitor/                    MONITOR schema DDL (RECON_COUNTS, BATCH_MANIFEST, DQ_ISSUE_REGISTER, ...)

kafka-connect/templates/   S3 source / Snowflake sink / S3 reject-sink connector JSON templates
schema-registry/            Avro schema templates (source / valid / reject)

datazone-sync/              Nightly AWS DataZone -> CONFIG.PIPELINE_SCHEMA_CONFIG sync
lambda/                      manifest_watcher.py — S3 manifest.json -> Kafka control topic
scripts/                      deploy_pipeline.sh, replay_batch.sh, sample_data/
docs/data-contracts/          Sample YAML data contracts (DataZone governance layer)

generated/                  Rendered, pipeline-specific artifacts (output of dag_generator.py)
sample-data/                 Dummy S3 landing data (real .avro files) for two worked-example flows
```

## Config-driven pipelines

Everything about a pipeline lives in two Snowflake tables:

- **`CONFIG.PIPELINE_CONFIG`** — one row per pipeline: topics, tables, tier, SLA, retry policy, `INGESTION_MODE` (`STREAMING` or `BATCH`), governance references.
- **`CONFIG.PIPELINE_SCHEMA_CONFIG`** — one row per field per pipeline: data type, nullability, PII/CDE flags, length/range/allow-list constraints.

The seed data ([`config/seed/`](config/seed/)) ships 5 example pipelines across custody, billing, and tax:

| Pipeline | Business area | Tier | Mode |
|---|---|---|---|
| `PIPE_CUSTODY_POS_001` | Custody positions | Platinum | Streaming |
| `PIPE_CUSTODY_SECTXN_001` | Custody security transactions | Standard | Streaming |
| `PIPE_CUSTODY_CASHTXN_001` | Custody cash transactions | Standard | Streaming |
| `PIPE_BILLING_INVOICE_001` | Client billing invoices | Standard | Batch (daily) |
| `PIPE_TAX_WITHHOLDING_001` | Tax withholding positions | Standard | Batch (daily) |

`INGESTION_MODE` matters: streaming pipelines run their Snowflake task DAG every minute against the platform's 2-minute SLA; batch pipelines run once a day on a cron schedule and are the only ones that run the `VOLUME_CHECK` DQ gate (a daily-baseline stddev check is meaningless against a 1-minute tick).

## Getting started

**Prerequisites:** Python 3.11+, Java 17 + Maven (for building the two services), a Snowflake account (for a live deploy).

```bash
# Render every active pipeline's artifacts from the seed data (no Snowflake connection needed)
pip install -r snowflake/dag-generator/requirements.txt
python snowflake/dag-generator/dag_generator.py --all --offline-seed-dir config/seed --output-dir generated

# Or render + apply against a live Snowflake account
export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PRIVATE_KEY_PATH=...
python snowflake/dag-generator/dag_generator.py --all --apply
```

```bash
# Build the two Java services
cd preprocessor && mvn clean package
cd ../topic-monitor && mvn clean package
```

> This repo was developed and generated on a machine with JDK 8 only (no Maven) — the Java modules are complete and reviewed but not build-verified in this environment. Build them in a real JDK 17 + Maven environment before deploying.

## Adding a new pipeline

1. Insert a row into `CONFIG.PIPELINE_CONFIG` (topics, tables, tier, SLA, `INGESTION_MODE`).
2. Insert its field list into `CONFIG.PIPELINE_SCHEMA_CONFIG` (one row per field).
3. Run `dag_generator.py` — it renders Avro schemas, Bronze/Silver/Gold DDL, stored procs, the task DAG, the secured view, the private listing, and the three Kafka Connect connector configs.
4. Deploy the connectors and apply the generated Snowflake SQL (or run with `--apply` to do both).

No Java, Python, or Jinja2 template changes required — see [`config/seed/pipeline_config_seed.sql`](config/seed/pipeline_config_seed.sql) and [`config/seed/pipeline_schema_config_seed.sql`](config/seed/pipeline_schema_config_seed.sql) for worked examples across five different business areas.

## Worked example: two sample flows

[`sample-data/`](sample-data/) and [`scripts/sample_data/`](scripts/sample_data/) contain a runnable, end-to-end example built on two pipelines — one of each `INGESTION_MODE`:

- **`PIPE_CUSTODY_SECTXN_001`** (streaming) — custody security transactions
- **`PIPE_TAX_WITHHOLDING_001`** (batch) — tax withholding positions

Each includes:
- Real binary `.avro` sample records + `manifest.json`, laid out exactly as the source system would land them in S3 (`sample-data/<business_area>/raw/<pipeline_id>/<date>/<batch_id>/`), including one deliberately invalid record per batch to exercise the reject path.
- `scripts/sample_data/<pipeline_id>_bronze_sample.sql` — plants the valid records directly into Bronze plus a `BALANCED` `MONITOR.BATCH_MANIFEST` row, so the generated task DAG can be run immediately (`EXECUTE TASK ORCHESTRATION.<pipeline_id>_ROOT_TASK`) against a real Snowflake account without needing live Kafka/MSK.

Regenerate either with:
```bash
python scripts/sample_data/generate_sample_s3_data.py
python scripts/sample_data/generate_bronze_sample_sql.py
```

## Known limitations

- Java modules (`preprocessor/`, `topic-monitor/`) are manually reviewed but not compiled/tested in this environment (no JDK 17 + Maven available during development) — build and test before any real deployment.
- `sample-data/` and `generated/` are demonstration output, not meant to be treated as production artifacts — regenerate `generated/` from `config/seed/` (or a live `CONFIG` schema) rather than hand-editing it.
- No CI/CD pipeline is included in this repo; `scripts/deploy_pipeline.sh` is a reference deployment script, not a full CD system.
